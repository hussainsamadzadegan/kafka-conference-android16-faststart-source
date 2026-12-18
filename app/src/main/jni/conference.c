#include <jni.h>
#include <android/native_window_jni.h>
#include <android/log.h>
#include <gst/gst.h>
#include <gst/video/video.h>
#include <gst/app/gstappsrc.h>
#include <gst/app/gstappsink.h>
#include <gst/video/videooverlay.h>
#include <librdkafka/rdkafka.h>
#include <stdint.h>
#include <string.h>

typedef struct {
    GstElement *video,*audio;
    GstAppSrc *vsrc,*asrc;
    ANativeWindow *window;
    gint64 origin_us;
    GstClockTime local_origin;
    gint64 last_seen;
    gint decoded;
    guint64 video_rtp,unavailable;
} Peer;

typedef struct {
    gchar *broker,*room,*key,*video_topic,*audio_topic;
    GMutex mutex;
    GHashTable *windows,*peers;
    gint stop,delivery_errors,sent,received;
    GstClock *clock;
    GstElement *capture;
    GstAppSrc *video_in,*audio_in;
    gint width,height;
    gint camera_y,encoder_y,video_sent,video_frames;
    rd_kafka_t *producer,*consumer;
} Conference;

typedef struct { Conference *c; guint8 kind; } Capture;

static void call_text(JNIEnv *env,jobject activity,const char *method,const char *value){
    jclass cls=(*env)->GetObjectClass(env,activity);
    jmethodID m=(*env)->GetMethodID(env,cls,method,"(Ljava/lang/String;)V");
    jstring s=(*env)->NewStringUTF(env,value);
    if(m&&s)(*env)->CallVoidMethod(env,activity,m,s);
    if(s)(*env)->DeleteLocalRef(env,s);
    (*env)->DeleteLocalRef(env,cls);
}
static void report(JNIEnv *env,jobject activity,const char *value){
    __android_log_print(ANDROID_LOG_INFO,"KafkaConference","%s",value);
    call_text(env,activity,"onNativeStatus",value);
}
static void ready(JNIEnv *env,jobject activity){
    jclass cls=(*env)->GetObjectClass(env,activity);jmethodID m=(*env)->GetMethodID(env,cls,"onNativeReady","()V");
    if(m)(*env)->CallVoidMethod(env,activity,m);
    (*env)->DeleteLocalRef(env,cls);
}
static guint64 read_u64(const guint8 *b){guint64 v=0;for(int i=0;i<8;i++)v=(v<<8)|b[i];return v;}
static void write_u64(guint8 *b,guint64 v){for(int i=7;i>=0;i--){b[i]=(guint8)v;v>>=8;}}
static gboolean config(rd_kafka_conf_t *c,const char *k,const char *v,JNIEnv *env,jobject a){
    char e[512];if(rd_kafka_conf_set(c,k,v,e,sizeof(e))!=RD_KAFKA_CONF_OK){report(env,a,e);return FALSE;}return TRUE;
}
static void delivery(rd_kafka_t *rk,const rd_kafka_message_t *m,void *opaque){
    (void)rk;Conference *c=opaque;
    if(m->err){g_atomic_int_inc(&c->delivery_errors);__android_log_print(ANDROID_LOG_WARN,"KafkaConference","Kafka delivery: %s",rd_kafka_message_errstr(m));}
}
static void kafka_error(rd_kafka_t *rk,int code,const char *reason,void *opaque){
    (void)rk;(void)opaque;__android_log_print(ANDROID_LOG_WARN,"KafkaConference","Kafka %s: %s",rd_kafka_err2str((rd_kafka_resp_err_t)code),reason);
}
static gboolean create_topics(Conference *c,JNIEnv *env,jobject a){
    char err[512];const char *topics[]={c->video_topic,c->audio_topic};rd_kafka_NewTopic_t *request[2]={NULL,NULL};
    for(int i=0;i<2;i++){
        request[i]=rd_kafka_NewTopic_new(topics[i],1,1,err,sizeof(err));
        if(!request[i]){report(env,a,err);for(int j=0;j<i;j++)rd_kafka_NewTopic_destroy(request[j]);return FALSE;}
        rd_kafka_NewTopic_set_config(request[i],"retention.ms","60000");
    }
    rd_kafka_queue_t *queue=rd_kafka_queue_new(c->producer);
    rd_kafka_AdminOptions_t *opts=rd_kafka_AdminOptions_new(c->producer,RD_KAFKA_ADMIN_OP_CREATETOPICS);
    rd_kafka_AdminOptions_set_request_timeout(opts,8000,err,sizeof(err));
    rd_kafka_CreateTopics(c->producer,request,2,opts,queue);
    rd_kafka_event_t *event=NULL;gboolean ok=FALSE;
    for(int i=0;i<90&&!g_atomic_int_get(&c->stop);i++){event=rd_kafka_queue_poll(queue,100);if(event)break;}
    if(event){
        rd_kafka_resp_err_t e=rd_kafka_event_error(event);
        if(e)report(env,a,rd_kafka_event_error_string(event));
        else{
            const rd_kafka_CreateTopics_result_t *result=rd_kafka_event_CreateTopics_result(event);size_t n=0;
            const rd_kafka_topic_result_t **r=result?rd_kafka_CreateTopics_result_topics(result,&n):NULL;
            ok=n==2;
            for(size_t i=0;i<n;i++){e=rd_kafka_topic_result_error(r[i]);if(e&&e!=RD_KAFKA_RESP_ERR_TOPIC_ALREADY_EXISTS){report(env,a,rd_kafka_topic_result_error_string(r[i]));ok=FALSE;}}
        }rd_kafka_event_destroy(event);
    }else if(!g_atomic_int_get(&c->stop))report(env,a,"Kafka topic administration timed out; check broker and advertised.listeners.");
    rd_kafka_AdminOptions_destroy(opts);rd_kafka_queue_destroy(queue);for(int i=0;i<2;i++)rd_kafka_NewTopic_destroy(request[i]);return ok;
}
static gboolean connect_kafka(Conference *c,JNIEnv *env,jobject a){
    char err[512],msg[384];rd_kafka_conf_t *conf=rd_kafka_conf_new();
    if(!config(conf,"bootstrap.servers",c->broker,env,a)||!config(conf,"acks","1",env,a)||
       !config(conf,"enable.idempotence","false",env,a)||!config(conf,"linger.ms","0",env,a)||
       !config(conf,"compression.type","none",env,a)||!config(conf,"message.timeout.ms","3500",env,a)||
       !config(conf,"queue.buffering.max.messages","4096",env,a)||!config(conf,"socket.timeout.ms","4000",env,a)){
        rd_kafka_conf_destroy(conf);return FALSE;}
    rd_kafka_conf_set_opaque(conf,c);rd_kafka_conf_set_dr_msg_cb(conf,delivery);rd_kafka_conf_set_error_cb(conf,kafka_error);
    c->producer=rd_kafka_new(RD_KAFKA_PRODUCER,conf,err,sizeof(err));if(!c->producer){report(env,a,err);rd_kafka_conf_destroy(conf);return FALSE;}
    const struct rd_kafka_metadata *md=NULL;rd_kafka_resp_err_t e=rd_kafka_metadata(c->producer,0,NULL,&md,5000);
    if(e){g_snprintf(msg,sizeof(msg),"Kafka metadata: %s. Verify PC hotspot IP:9092 and Firewall.",rd_kafka_err2str(e));report(env,a,msg);return FALSE;}
    gboolean loopback=FALSE;
    for(int i=0;i<md->broker_cnt;i++){const char *h=md->brokers[i].host;g_snprintf(msg,sizeof(msg),"Advertised Kafka broker: %s:%d",h,md->brokers[i].port);report(env,a,msg);
        if(!g_ascii_strcasecmp(h,"localhost")||!strncmp(h,"127.",4)||!strcmp(h,"::1"))loopback=TRUE;}
    rd_kafka_metadata_destroy(md);
    if(loopback&&strncmp(c->broker,"127.",4)&&strncmp(c->broker,"localhost:",10)){report(env,a,"Kafka advertises localhost; set advertised.listeners to PC hotspot IPv4:9092.");return FALSE;}
    if(g_atomic_int_get(&c->stop)||!create_topics(c,env,a))return FALSE;
    conf=rd_kafka_conf_new();
    if(!config(conf,"bootstrap.servers",c->broker,env,a)||!config(conf,"group.id",c->key,env,a)||
       !config(conf,"enable.auto.commit","false",env,a)||!config(conf,"enable.auto.offset.store","false",env,a)||
       !config(conf,"auto.offset.reset","latest",env,a)||!config(conf,"fetch.wait.max.ms","20",env,a)||
       !config(conf,"socket.timeout.ms","4000",env,a)){
        rd_kafka_conf_destroy(conf);return FALSE;}
    rd_kafka_conf_set_error_cb(conf,kafka_error);
    c->consumer=rd_kafka_new(RD_KAFKA_CONSUMER,conf,err,sizeof(err));if(!c->consumer){report(env,a,err);rd_kafka_conf_destroy(conf);return FALSE;}
    rd_kafka_poll_set_consumer(c->consumer);
    rd_kafka_topic_partition_list_t *list=rd_kafka_topic_partition_list_new(2);const char *topics[]={c->video_topic,c->audio_topic};gboolean ok=TRUE;
    for(int i=0;i<2;i++){
        int64_t lo,hi;e=rd_kafka_query_watermark_offsets(c->consumer,topics[i],0,&lo,&hi,5000);
        if(e){g_snprintf(msg,sizeof(msg),"Topic leader %s: %s",topics[i],rd_kafka_err2str(e));report(env,a,msg);ok=FALSE;break;}
        rd_kafka_topic_partition_list_add(list,topics[i],0)->offset=hi;
    }
    if(ok){e=rd_kafka_assign(c->consumer,list);if(e){report(env,a,rd_kafka_err2str(e));ok=FALSE;}}
    rd_kafka_topic_partition_list_destroy(list);
    if(ok)report(env,a,"Kafka metadata and both partition leaders reachable. Direct Kafka connection ready.");
    return ok;
}
/* Mean luma of a sparse grid over the central half of an I420 picture.
 * Never save image bytes or send diagnostics to Kafka. */
static gint sample_y(const guint8 *y,gint w,gint h,gint stride){
    guint64 sum=0,count=0;
    for(gint row=h/4;row<h*3/4;row+=8)
        for(gint col=w/4;col<w*3/4;col+=8){
            sum+=y[(gssize)row*stride+col];count++;
        }
    return count?(gint)(sum/count):-1;
}
static GstPadProbeReturn before_vp8(GstPad *pad,GstPadProbeInfo *info,gpointer user){
    Conference *c=user;
    GstBuffer *b=GST_PAD_PROBE_INFO_BUFFER(info);
    GstCaps *caps=gst_pad_get_current_caps(pad);GstVideoInfo vi;GstVideoFrame f;
    if(b&&caps&&gst_video_info_from_caps(&vi,caps)&&gst_video_frame_map(&f,&vi,b,GST_MAP_READ)){
        g_atomic_int_set(&c->encoder_y,sample_y(GST_VIDEO_FRAME_PLANE_DATA(&f,0),
            GST_VIDEO_FRAME_WIDTH(&f),GST_VIDEO_FRAME_HEIGHT(&f),GST_VIDEO_FRAME_PLANE_STRIDE(&f,0)));
        gst_video_frame_unmap(&f);
    }
    if(caps)gst_caps_unref(caps);
    return GST_PAD_PROBE_OK;
}
static GstPadProbeReturn after_vp8(GstPad *pad,GstPadProbeInfo *info,gpointer user){
    (void)pad;(void)info;Peer *p=user;g_atomic_int_inc(&p->decoded);return GST_PAD_PROBE_OK;
}
static void watch_pad(GstElement *pipeline,const gchar *name,const gchar *side,GstPadProbeCallback cb,gpointer data){
    GstElement *el=gst_bin_get_by_name(GST_BIN(pipeline),name);
    if(!el)return;
    GstPad *pad=gst_element_get_static_pad(el,side);
    if(pad){gst_pad_add_probe(pad,GST_PAD_PROBE_TYPE_BUFFER,cb,data,NULL);gst_object_unref(pad);}
    gst_object_unref(el);
}
static GstFlowReturn publish_sample(GstAppSink *sink,gpointer opaque){
    Capture *cap=opaque;Conference *c=cap->c;GstSample *sample=gst_app_sink_pull_sample(sink);if(!sample)return GST_FLOW_EOS;
    if(!g_atomic_int_get(&c->stop)){
        GstBuffer *b=gst_sample_get_buffer(sample);GstMapInfo m;
        if(b&&gst_buffer_map(b,&m,GST_MAP_READ)){
            GstClockTime pts=GST_BUFFER_PTS(b);
            if(m.size>=12&&m.size<=1200&&GST_CLOCK_TIME_IS_VALID(pts)){
                guint8 timestamp[8];write_u64(timestamp,pts/GST_USECOND);
                rd_kafka_headers_t *headers=rd_kafka_headers_new(1);
                rd_kafka_header_add(headers,"pts-us",-1,(const void*)timestamp,8);
                const char *topic=cap->kind?c->audio_topic:c->video_topic;
                rd_kafka_resp_err_t e=rd_kafka_producev(c->producer,
                    RD_KAFKA_V_TOPIC(topic),
                    RD_KAFKA_V_PARTITION(0),RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                    RD_KAFKA_V_KEY(c->key,strlen(c->key)),RD_KAFKA_V_VALUE(m.data,m.size),
                    RD_KAFKA_V_HEADERS(headers),RD_KAFKA_V_END);
                if(e){rd_kafka_headers_destroy(headers);g_atomic_int_inc(&c->delivery_errors);}
                else {
                    g_atomic_int_inc(&c->sent);
                    if(!cap->kind){
                        g_atomic_int_inc(&c->video_sent);
                        if(m.data[1]&0x80)g_atomic_int_inc(&c->video_frames);
                    }
                }
            }gst_buffer_unmap(b,&m);
        }
    }
    gst_sample_unref(sample);return GST_FLOW_OK;
}
static GstElement *parse(const char *desc,JNIEnv *env,jobject a){
    GError *error=NULL;GstElement *p=gst_parse_launch(desc,&error);
    if(error||!p){report(env,a,error?error->message:"GStreamer pipeline creation failed");g_clear_error(&error);if(p)gst_object_unref(p);return NULL;}return p;
}
static gboolean start_capture(Conference *c,Capture *v,Capture *a,JNIEnv *env,jobject activity){
    c->capture=parse(
      "appsrc name=vin is-live=true do-timestamp=false format=time block=false max-buffers=3 max-bytes=0 leaky-type=downstream "
      "! videoconvert ! videoscale add-borders=true ! videorate drop-only=true ! video/x-raw,format=I420,width=640,height=480,framerate=15/1 "
      "! vp8enc name=encoder deadline=1 target-bitrate=520000 keyframe-max-dist=15 threads=2 ! rtpvp8pay pt=96 mtu=1200 picture-id-mode=0 "
      "! appsink name=vout emit-signals=true async=false sync=false max-buffers=30 drop=true "
      "appsrc name=ain is-live=true do-timestamp=false format=time block=false max-buffers=20 max-bytes=0 leaky-type=downstream "
      "caps=audio/x-raw,format=S16LE,rate=16000,channels=1,layout=interleaved "
      "! audioconvert ! audio/x-raw,format=S16BE,rate=16000,channels=1 ! rtpL16pay pt=97 mtu=1200 max-ptime=20000000 "
      "! appsink name=aout emit-signals=true async=false sync=false max-buffers=30 drop=true",env,activity);
    if(!c->capture)return FALSE;
    g_atomic_int_set(&c->camera_y,-1);g_atomic_int_set(&c->encoder_y,-1);
    watch_pad(c->capture,"encoder","sink",before_vp8,c);
    gst_pipeline_use_clock(GST_PIPELINE(c->capture),c->clock);
    GstElement *vo=gst_bin_get_by_name(GST_BIN(c->capture),"vout"),*ao=gst_bin_get_by_name(GST_BIN(c->capture),"aout");
    GstAppSrc *vi=GST_APP_SRC(gst_bin_get_by_name(GST_BIN(c->capture),"vin")),*ai=GST_APP_SRC(gst_bin_get_by_name(GST_BIN(c->capture),"ain"));
    if(!vo||!ao||!vi||!ai){if(vo)gst_object_unref(vo);if(ao)gst_object_unref(ao);if(vi)gst_object_unref(vi);if(ai)gst_object_unref(ai);return FALSE;}
    g_signal_connect(vo,"new-sample",G_CALLBACK(publish_sample),v);g_signal_connect(ao,"new-sample",G_CALLBACK(publish_sample),a);
    gst_object_unref(vo);gst_object_unref(ao);
    g_mutex_lock(&c->mutex);c->video_in=vi;c->audio_in=ai;g_mutex_unlock(&c->mutex);
    return gst_element_set_state(c->capture,GST_STATE_PLAYING)!=GST_STATE_CHANGE_FAILURE;
}
static void stop_capture(Conference *c){
    g_mutex_lock(&c->mutex);GstAppSrc *v=c->video_in,*a=c->audio_in;c->video_in=NULL;c->audio_in=NULL;g_mutex_unlock(&c->mutex);
    if(c->capture)gst_element_set_state(c->capture,GST_STATE_NULL);
    if(v)gst_object_unref(v);
    if(a)gst_object_unref(a);
    if(c->capture){gst_object_unref(c->capture);c->capture=NULL;}
}
static void close_video(Peer *p){
    if(p->video){gst_element_set_state(p->video,GST_STATE_NULL);GstElement *sink=gst_bin_get_by_name(GST_BIN(p->video),"display");
        if(sink){gst_video_overlay_set_window_handle(GST_VIDEO_OVERLAY(sink),0);gst_object_unref(sink);}
        if(p->vsrc)gst_object_unref(p->vsrc);
        gst_object_unref(p->video);p->video=NULL;p->vsrc=NULL;}
    if(p->window){ANativeWindow_release(p->window);p->window=NULL;}
}
static void peer_destroy(gpointer data){
    Peer *p=data;close_video(p);if(p->audio){gst_element_set_state(p->audio,GST_STATE_NULL);if(p->asrc)gst_object_unref(p->asrc);gst_object_unref(p->audio);}g_free(p);
}
static void window_destroy(gpointer window){ANativeWindow_release(window);}
static void sync_surface(Conference *c,const char *key,Peer *p,JNIEnv *env,jobject a){
    g_mutex_lock(&c->mutex);ANativeWindow *w=g_hash_table_lookup(c->windows,key);if(w)ANativeWindow_acquire(w);g_mutex_unlock(&c->mutex);
    if(w==p->window){if(w)ANativeWindow_release(w);return;}
    close_video(p);if(!w)return;p->window=w;
    p->video=parse(
        "appsrc name=in is-live=true do-timestamp=false format=time block=false max-buffers=256 max-bytes=0 leaky-type=downstream "
        "caps=application/x-rtp,media=video,clock-rate=90000,encoding-name=VP8,payload=96 "
        "! rtpjitterbuffer name=vj latency=10000 faststart-min-packets=3 drop-on-latency=false do-lost=true ! rtpvp8depay wait-for-keyframe=true ! vp8dec name=decoder ! videoconvert ! glimagesink name=display sync=false",env,a);
    if(!p->video)return;
    watch_pad(p->video,"decoder","src",after_vp8,p);
    gst_pipeline_use_clock(GST_PIPELINE(p->video),c->clock);
    p->vsrc=GST_APP_SRC(gst_bin_get_by_name(GST_BIN(p->video),"in"));
    GstElement *sink=gst_bin_get_by_name(GST_BIN(p->video),"display");
    if(!sink||!p->vsrc||!GST_IS_VIDEO_OVERLAY(sink)){if(sink)gst_object_unref(sink);report(env,a,"Video overlay unavailable");return;}
    gst_video_overlay_set_window_handle(GST_VIDEO_OVERLAY(sink),(guintptr)w);gst_object_unref(sink);
    if(gst_element_set_state(p->video,GST_STATE_PLAYING)==GST_STATE_CHANGE_FAILURE)report(env,a,"Video pipeline PLAYING failed");
}
static gboolean start_audio(Conference *c,Peer *p,JNIEnv *env,jobject a){
    p->audio=parse(
        "appsrc name=in is-live=true do-timestamp=false format=time block=false max-buffers=128 max-bytes=0 leaky-type=downstream "
        "caps=application/x-rtp,media=audio,clock-rate=16000,encoding-name=L16,channels=1,payload=97 "
        "! rtpjitterbuffer name=aj latency=10000 faststart-min-packets=3 drop-on-latency=false do-lost=true ! rtpL16depay ! audioconvert ! audioresample ! openslessink sync=false",env,a);
    if(!p->audio)return FALSE;
    gst_pipeline_use_clock(GST_PIPELINE(p->audio),c->clock);p->asrc=GST_APP_SRC(gst_bin_get_by_name(GST_BIN(p->audio),"in"));
    return p->asrc&&gst_element_set_state(p->audio,GST_STATE_PLAYING)!=GST_STATE_CHANGE_FAILURE;
}
static void inject(Conference *c,Peer *p,int kind,guint64 pts,const void *bytes,size_t n){
    GstElement *pipeline=kind?p->audio:p->video;GstAppSrc *src=kind?p->asrc:p->vsrc;
    if(!pipeline||!src){if(!kind)p->unavailable++;return;}
    GstClockTime now=gst_clock_get_time(c->clock);
    if(p->origin_us<0){p->origin_us=(gint64)pts;p->local_origin=now+150*GST_MSECOND;}
    gint64 mapped=(gint64)p->local_origin+((gint64)pts-p->origin_us)*(gint64)GST_USECOND;
    if(mapped<(gint64)now-2*(gint64)GST_SECOND||mapped>(gint64)now+3*(gint64)GST_SECOND){
        p->origin_us=(gint64)pts;p->local_origin=now+150*GST_MSECOND;mapped=(gint64)p->local_origin;}
    GstClockTime base=gst_element_get_base_time(pipeline);if(mapped<(gint64)base)return;
    GstBuffer *b=gst_buffer_new_allocate(NULL,n,NULL);if(!b)return;gst_buffer_fill(b,0,bytes,n);
    GST_BUFFER_PTS(b)=(GstClockTime)mapped-base;GST_BUFFER_DTS(b)=GST_CLOCK_TIME_NONE;
    gst_app_src_push_buffer(src,b);
}
static gboolean bus_error(GstElement *p,JNIEnv *env,jobject a){
    if(!p)return FALSE;
    GstBus *bus=gst_element_get_bus(p);GstMessage *m=gst_bus_pop_filtered(bus,GST_MESSAGE_ERROR);
    if(m){GError *e=NULL;gchar *debug=NULL;gst_message_parse_error(m,&e,&debug);report(env,a,e?e->message:"GStreamer error");g_clear_error(&e);g_free(debug);gst_message_unref(m);}
    gst_object_unref(bus);return m!=NULL;
}
static gboolean valid_key(const char *key,size_t size){
    if(!key||size<38||size>100)return FALSE;
    for(size_t i=0;i<size;i++)if((unsigned char)key[i]<32||(unsigned char)key[i]>126)return FALSE;
    return memchr(key,'|',size)!=NULL;
}
static void receive(Conference *c,rd_kafka_message_t *m,JNIEnv *env,jobject a){
    if(m->err){if(m->err!=RD_KAFKA_RESP_ERR__PARTITION_EOF)report(env,a,rd_kafka_message_errstr(m));return;}
    if(!valid_key(m->key,m->key_len)||m->len<12||m->len>1200||!m->payload)return;
    if(strlen(c->key)==m->key_len&&!memcmp(c->key,m->key,m->key_len))return;
    guint8 *b=m->payload;int kind=strcmp(rd_kafka_topic_name(m->rkt),c->video_topic)!=0;
    if((b[0]&192)!=128||(b[1]&127)!=(kind?97:96))return;
    rd_kafka_headers_t *headers=NULL;const void *value=NULL;size_t len=0;
    if(rd_kafka_message_headers(m,&headers)||rd_kafka_header_get_last(headers,"pts-us",&value,&len)||len!=8)return;
    guint64 pts=read_u64(value);if(pts>G_GUINT64_CONSTANT(31536000000000))return;
    gchar key[101];memcpy(key,m->key,m->key_len);key[m->key_len]=0;
    Peer *p=g_hash_table_lookup(c->peers,key);
    if(!p){if(g_hash_table_size(c->peers)>=8)return;p=g_new0(Peer,1);p->origin_us=-1;g_hash_table_insert(c->peers,g_strdup(key),p);call_text(env,a,"onNativePeer",key);}
    p->last_seen=g_get_monotonic_time();
    if(!kind)p->video_rtp++;
    if(kind){if(!p->audio&&!start_audio(c,p,env,a))return;}else sync_surface(c,key,p,env,a);
    inject(c,p,kind,pts,m->payload,m->len);g_atomic_int_inc(&c->received);
}
static void sweep(Conference *c,JNIEnv *env,jobject a){
    GHashTableIter iter;gpointer k,v;gint64 now=g_get_monotonic_time();g_hash_table_iter_init(&iter,c->peers);
    while(g_hash_table_iter_next(&iter,&k,&v)){Peer *p=v;
        if(now-p->last_seen>15*G_USEC_PER_SEC){call_text(env,a,"onNativePeerLeft",k);g_mutex_lock(&c->mutex);g_hash_table_remove(c->windows,k);g_mutex_unlock(&c->mutex);g_hash_table_iter_remove(&iter);}
        else{sync_surface(c,k,p,env,a);bus_error(p->video,env,a);bus_error(p->audio,env,a);}}
}
static void diagnostic_counts(Conference *c,JNIEnv *env,jobject a){
    guint64 rx=0,decoded=0,lost=0,late=0,unavailable=0;
    GHashTableIter iter;gpointer k,v;
    g_hash_table_iter_init(&iter,c->peers);
    while(g_hash_table_iter_next(&iter,&k,&v)){
        Peer *p=v;guint64 l=0,t=0;
        if(p->video){
            GstElement *j=gst_bin_get_by_name(GST_BIN(p->video),"vj");
            if(j){
                GstStructure *st=NULL;g_object_get(j,"stats",&st,NULL);
                if(st){
                    gst_structure_get_uint64(st,"num-lost",&l);
                    gst_structure_get_uint64(st,"num-late",&t);gst_structure_free(st);
                }
                gst_object_unref(j);
            }
        }
        gint frames=g_atomic_int_get(&p->decoded);
        rx+=p->video_rtp;decoded+=frames;lost+=l;late+=t;unavailable+=p->unavailable;
        __android_log_print(ANDROID_LOG_INFO,"KafkaConference",
            "%s video=%" G_GUINT64_FORMAT " decoded=%d lost=%" G_GUINT64_FORMAT
            " late=%" G_GUINT64_FORMAT " noSurface=%" G_GUINT64_FORMAT "\n",
            (const char*)k,p->video_rtp,frames,l,t,p->unavailable);
    }
    gchar status[384];
    g_snprintf(status,sizeof(status),
        "PTS / sync off / JB 10s / fast start 3 | TX %d RX %d errors %d | peers %u\n"
        "Y cam %d enc %d | sent %d frames (%d RTP)\n"
        "Video RX %" G_GUINT64_FORMAT " decoded %" G_GUINT64_FORMAT " lost %" G_GUINT64_FORMAT
        " late %" G_GUINT64_FORMAT " noSurface %" G_GUINT64_FORMAT,
        g_atomic_int_get(&c->sent),g_atomic_int_get(&c->received),g_atomic_int_get(&c->delivery_errors),
        g_hash_table_size(c->peers),g_atomic_int_get(&c->camera_y),g_atomic_int_get(&c->encoder_y),
        g_atomic_int_get(&c->video_frames),g_atomic_int_get(&c->video_sent),rx,decoded,lost,late,unavailable);
    call_text(env,a,"onNativeCounters",status);
}
static gchar *jstr(JNIEnv *env,jstring s){const char *c=(*env)->GetStringUTFChars(env,s,NULL);if(!c)return NULL;gchar *r=g_strdup(c);(*env)->ReleaseStringUTFChars(env,s,c);return r;}
JNIEXPORT jlong JNICALL Java_com_example_kafkaconference_gst_MainActivity_nativeCreate(JNIEnv *env,jobject a,jstring broker,jstring room,jstring key){
    (void)a;Conference *c=g_new0(Conference,1);c->broker=jstr(env,broker);c->room=jstr(env,room);c->key=jstr(env,key);
    c->video_topic=g_strdup_printf("vc.%s.video",c->room);c->audio_topic=g_strdup_printf("vc.%s.audio",c->room);
    g_mutex_init(&c->mutex);c->windows=g_hash_table_new_full(g_str_hash,g_str_equal,g_free,window_destroy);c->peers=g_hash_table_new_full(g_str_hash,g_str_equal,g_free,peer_destroy);
    c->clock=gst_system_clock_obtain();return (jlong)(intptr_t)c;
}
JNIEXPORT void JNICALL Java_com_example_kafkaconference_gst_MainActivity_nativeRun(JNIEnv *env,jobject a,jlong h){
    Conference *c=(Conference*)(intptr_t)h;Capture video={c,0},audio={c,1};gboolean failed=FALSE;
    if(!connect_kafka(c,env,a)||g_atomic_int_get(&c->stop)){failed=TRUE;goto end;}
    if(!start_capture(c,&video,&audio,env,a)){report(env,a,"GStreamer capture setup failed");failed=TRUE;goto end;}
    ready(env,a);gint64 next=g_get_monotonic_time()+G_USEC_PER_SEC;
    while(!g_atomic_int_get(&c->stop)){
        rd_kafka_message_t *m=rd_kafka_consumer_poll(c->consumer,20);if(m){receive(c,m,env,a);rd_kafka_message_destroy(m);}
        rd_kafka_poll(c->producer,0);
        if(g_get_monotonic_time()>=next){
            if(bus_error(c->capture,env,a)){failed=TRUE;break;}
            sweep(c,env,a);diagnostic_counts(c,env,a);
            next=g_get_monotonic_time()+G_USEC_PER_SEC;
        }
    }
end:
    g_atomic_int_set(&c->stop,1);stop_capture(c);g_hash_table_remove_all(c->peers);
    if(c->consumer){rd_kafka_consumer_close(c->consumer);rd_kafka_destroy(c->consumer);c->consumer=NULL;}
    if(c->producer){rd_kafka_flush(c->producer,1000);rd_kafka_destroy(c->producer);c->producer=NULL;}
    if(!failed)report(env,a,"Disconnected");
}
JNIEXPORT void JNICALL Java_com_example_kafkaconference_gst_MainActivity_nativeStop(JNIEnv *env,jobject a,jlong h){(void)env;(void)a;Conference *c=(Conference*)(intptr_t)h;g_atomic_int_set(&c->stop,1);}
JNIEXPORT void JNICALL Java_com_example_kafkaconference_gst_MainActivity_nativeDestroy(JNIEnv *env,jobject a,jlong h){
    (void)env;(void)a;Conference *c=(Conference*)(intptr_t)h;
    g_hash_table_unref(c->peers);g_hash_table_unref(c->windows);gst_object_unref(c->clock);g_mutex_clear(&c->mutex);
    g_free(c->broker);g_free(c->room);g_free(c->key);g_free(c->video_topic);g_free(c->audio_topic);g_free(c);
}
JNIEXPORT void JNICALL Java_com_example_kafkaconference_gst_MainActivity_nativeSurface(JNIEnv *env,jobject a,jlong h,jstring id,jobject surface){
    (void)a;Conference *c=(Conference*)(intptr_t)h;gchar *key=jstr(env,id);if(!key)return;
    ANativeWindow *w=surface?ANativeWindow_fromSurface(env,surface):NULL;
    g_mutex_lock(&c->mutex);if(w)g_hash_table_replace(c->windows,key,w);else{g_hash_table_remove(c->windows,key);g_free(key);}g_mutex_unlock(&c->mutex);
}
JNIEXPORT void JNICALL Java_com_example_kafkaconference_gst_MainActivity_nativeVideo(JNIEnv *env,jobject a,jlong h,jbyteArray data,jint width,jint height,jlong pts){
    (void)a;Conference *c=(Conference*)(intptr_t)h;
    if(g_atomic_int_get(&c->stop)||width<16||height<16||width>1920||height>1920||width*height>1920*1080||width%8||height%8||pts<0)return;
    jsize n=(*env)->GetArrayLength(env,data);if(n!=width*height*3/2)return;
    g_mutex_lock(&c->mutex);GstAppSrc *src=c->video_in;
    if(src){gst_object_ref(src);if(c->width!=width||c->height!=height){GstCaps *caps=gst_caps_new_simple("video/x-raw","format",G_TYPE_STRING,"I420","width",G_TYPE_INT,width,"height",G_TYPE_INT,height,"framerate",GST_TYPE_FRACTION,15,1,NULL);gst_app_src_set_caps(src,caps);gst_caps_unref(caps);c->width=width;c->height=height;}}
    g_mutex_unlock(&c->mutex);if(!src)return;
    GstBuffer *b=gst_buffer_new_allocate(NULL,n,NULL);GstMapInfo map;if(b&&gst_buffer_map(b,&map,GST_MAP_WRITE)){(*env)->GetByteArrayRegion(env,data,0,n,(jbyte*)map.data);
        g_atomic_int_set(&c->camera_y,sample_y(map.data,width,height,width));
        gst_buffer_unmap(b,&map);GST_BUFFER_PTS(b)=(GstClockTime)pts*GST_USECOND;GST_BUFFER_DURATION(b)=GST_SECOND/15;gst_app_src_push_buffer(src,b);}else if(b)gst_buffer_unref(b);gst_object_unref(src);
}
JNIEXPORT void JNICALL Java_com_example_kafkaconference_gst_MainActivity_nativeAudio(JNIEnv *env,jobject a,jlong h,jbyteArray data,jlong pts){
    (void)a;Conference *c=(Conference*)(intptr_t)h;if(g_atomic_int_get(&c->stop)||pts<0)return;jsize n=(*env)->GetArrayLength(env,data);if(n!=640)return;
    g_mutex_lock(&c->mutex);GstAppSrc *src=c->audio_in;if(src)gst_object_ref(src);g_mutex_unlock(&c->mutex);if(!src)return;
    GstBuffer *b=gst_buffer_new_allocate(NULL,n,NULL);GstMapInfo map;if(b&&gst_buffer_map(b,&map,GST_MAP_WRITE)){(*env)->GetByteArrayRegion(env,data,0,n,(jbyte*)map.data);gst_buffer_unmap(b,&map);GST_BUFFER_PTS(b)=(GstClockTime)pts*GST_USECOND;GST_BUFFER_DURATION(b)=20*GST_MSECOND;gst_app_src_push_buffer(src,b);}else if(b)gst_buffer_unref(b);gst_object_unref(src);
}
