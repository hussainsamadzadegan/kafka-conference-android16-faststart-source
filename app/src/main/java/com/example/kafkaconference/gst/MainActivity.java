package com.example.kafkaconference.gst;

import android.Manifest;
import android.app.Activity;
import android.content.Context;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.graphics.ImageFormat;
import android.hardware.camera2.*;
import android.media.*;
import android.os.*;
import android.util.Size;
import android.util.Range;
import android.view.*;
import android.widget.*;
import org.freedesktop.gstreamer.GStreamer;
import java.nio.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

public final class MainActivity extends Activity {
    static { System.loadLibrary("gstreamer_android");System.loadLibrary("kafka_conference"); }
    private native long nativeCreate(String broker,String room,String key);
    private native void nativeRun(long handle);
    private native void nativeStop(long handle);
    private native void nativeDestroy(long handle);
    private native void nativeSurface(long handle,String key,Surface surface);
    private native void nativeVideo(long handle,byte[] i420,int width,int height,long ptsUs);
    private native void nativeAudio(long handle,byte[] pcm,long ptsUs);

    private EditText broker,room,name;
    private Button join,leave;
    private Switch cameraSwitch,micSwitch;
    private TextView status,counters,logView;
    private LinearLayout tiles;
    private final StringBuilder logs=new StringBuilder();
    private volatile Session active;
    private boolean destroyed;
    int dp(int d){return (int)(d*getResources().getDisplayMetrics().density+.5f);}

    @Override public void onCreate(Bundle b){
        super.onCreate(b);
        try{GStreamer.init(this);}catch(Exception e){Toast.makeText(this,"GStreamer initialization: "+e,Toast.LENGTH_LONG).show();finish();return;}
        getWindow().addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);
        LinearLayout l=new LinearLayout(this);l.setOrientation(1);l.setBackgroundColor(0xff102034);l.setPadding(dp(12),dp(10),dp(12),dp(10));
        if(Build.VERSION.SDK_INT>=30)l.setOnApplyWindowInsetsListener((v,i)->{android.graphics.Insets a=i.getInsets(WindowInsets.Type.systemBars());l.setPadding(dp(12)+a.left,dp(10)+a.top,dp(12)+a.right,dp(10)+a.bottom);return i;});
        TextView title=new TextView(this);title.setText("Kafka Conference · Native");title.setTextSize(23);title.setTextColor(Color.WHITE);l.addView(title);
        broker=field(l,"PC hotspot IPv4:9092",getPreferences(0).getString("broker",""));
        room=field(l,"Room",getPreferences(0).getString("room","demo"));
        name=field(l,"Name",getPreferences(0).getString("name","Samsung"));
        LinearLayout buttons=new LinearLayout(this);join=new Button(this);join.setText("Join");leave=new Button(this);leave.setText("Leave");leave.setEnabled(false);
        buttons.addView(join,new LinearLayout.LayoutParams(0,-2,1));buttons.addView(leave,new LinearLayout.LayoutParams(0,-2,1));l.addView(buttons);
        LinearLayout switches=new LinearLayout(this);cameraSwitch=new Switch(this);cameraSwitch.setText("Send camera");cameraSwitch.setChecked(true);micSwitch=new Switch(this);micSwitch.setText("Send mic");micSwitch.setChecked(true);
        switches.addView(cameraSwitch,new LinearLayout.LayoutParams(0,-2,1));switches.addView(micSwitch,new LinearLayout.LayoutParams(0,-2,1));l.addView(switches);
        status=new TextView(this);status.setTextColor(0xffb7e5df);status.setText("Direct librdkafka · broker port 9092");l.addView(status);
        counters=new TextView(this);counters.setTextColor(0xffb7e5df);counters.setText("TX 0 | RX 0");l.addView(counters);
        logView=new TextView(this);logView.setTextSize(11);logView.setTextColor(0xffd0dbe8);logView.setTextIsSelectable(true);
        ScrollView logScroll=new ScrollView(this);logScroll.addView(logView);l.addView(logScroll,new LinearLayout.LayoutParams(-1,dp(112)));
        ScrollView scroll=new ScrollView(this);tiles=new LinearLayout(this);tiles.setOrientation(1);scroll.addView(tiles);l.addView(scroll,new LinearLayout.LayoutParams(-1,0,1));setContentView(l);
        join.setOnClickListener(v->requestJoin());leave.setOnClickListener(v->leave());
        cameraSwitch.setOnCheckedChangeListener((v,on)->{Session s=active;if(s!=null)s.videoEnabled=on;});
        micSwitch.setOnCheckedChangeListener((v,on)->{Session s=active;if(s!=null)s.audioEnabled=on;});
    }
    EditText field(LinearLayout l,String hint,String value){EditText e=new EditText(this);e.setSingleLine(true);e.setHint(hint);e.setText(value);l.addView(e);return e;}
    private void requestJoin(){
        if(active!=null)return;
        if(checkSelfPermission(Manifest.permission.CAMERA)!=PackageManager.PERMISSION_GRANTED||checkSelfPermission(Manifest.permission.RECORD_AUDIO)!=PackageManager.PERMISSION_GRANTED){
            requestPermissions(new String[]{Manifest.permission.CAMERA,Manifest.permission.RECORD_AUDIO},1);return;}
        start();
    }
    @Override public void onRequestPermissionsResult(int r,String[] p,int[] a){
        super.onRequestPermissionsResult(r,p,a);
        if(r==1){if(checkSelfPermission(Manifest.permission.CAMERA)==PackageManager.PERMISSION_GRANTED&&checkSelfPermission(Manifest.permission.RECORD_AUDIO)==PackageManager.PERMISSION_GRANTED)start();else status.setText("Camera and microphone permissions required");}
    }
    private void start(){
        if(active!=null||destroyed)return;
        String address=broker.getText().toString().trim(),r=room.getText().toString().trim(),n=name.getText().toString().trim();
        if(!r.matches("[A-Za-z0-9_-]{1,32}")||!n.matches("[A-Za-z0-9 _.-]{1,32}")){status.setText("Room/name: use 1–32 ASCII letters, numbers, allowed punctuation");return;}
        int colon=address.lastIndexOf(':');if(colon<1){status.setText("Enter the PC hotspot IPv4:9092");return;}
        try{int port=Integer.parseInt(address.substring(colon+1));if(port<1||port>65535)throw new NumberFormatException();}
        catch(NumberFormatException e){status.setText("Invalid broker port");return;}
        getPreferences(0).edit().putString("broker",address).putString("room",r).putString("name",n).apply();
        Session s=new Session(r,n);s.videoEnabled=cameraSwitch.isChecked();s.audioEnabled=micSwitch.isChecked();
        s.handle=nativeCreate(address,r,UUID.randomUUID().toString()+"|"+n);
        if(s.handle==0){status.setText("Native allocation failed");return;}
        active=s;join.setEnabled(false);leave.setEnabled(true);tiles.removeAllViews();logs.setLength(0);logView.setText("");counters.setText("TX 0 | RX 0");status.setText("Checking Kafka broker and room topics…");
        new Thread(()->{
            try{nativeRun(s.handle);}catch(Throwable e){note(s,"Native failure: "+e);}
            finally{
                s.stop();
                synchronized(s.lock){if(s.handle!=0){nativeDestroy(s.handle);s.handle=0;}}
                runOnUiThread(()->{if(!destroyed&&active==s){active=null;tiles.removeAllViews();join.setEnabled(true);leave.setEnabled(false);if(s.userLeft)status.setText("Left room");}});
            }
        },"native-kafka").start();
    }
    private void leave(){Session s=active;if(s==null)return;s.userLeft=true;s.stop();leave.setEnabled(false);status.setText("Stopping…");}
    @Override protected void onStop(){super.onStop();leave();}
    @Override protected void onDestroy(){destroyed=true;Session s=active;if(s!=null)s.stop();super.onDestroy();}
    private void note(Session s,String value){
        android.util.Log.i("KafkaConference",value);
        runOnUiThread(()->{if(!destroyed&&active==s){
            status.setText(value);logs.append(value).append('\n');if(logs.length()>10000)logs.delete(0,logs.length()-8000);logView.setText(logs.toString());
            ScrollView sv=(ScrollView)logView.getParent();sv.post(()->sv.fullScroll(View.FOCUS_DOWN));
        }});
    }
    // Called exclusively by JNI nativeRun's worker thread.
    private void onNativeStatus(String value){Session s=active;if(s!=null)note(s,value);}
    private void onNativeCounters(String value){Session s=active;runOnUiThread(()->{if(!destroyed&&active==s)counters.setText(value);});}
    private void onNativeReady(){
        Session s=active;if(s==null)return;
        runOnUiThread(()->{if(!destroyed&&active==s&&!s.closing.get()){status.setText("Joined "+s.room+" · direct Kafka");s.startMedia();}});
    }
    private void onNativePeer(String id){
        Session s=active;if(s==null)return;
        runOnUiThread(()->{
            if(destroyed||active!=s||s.closing.get()||s.views.containsKey(id))return;
            LinearLayout tile=new LinearLayout(this);tile.setOrientation(1);TextView label=new TextView(this);
            label.setText(id.substring(id.indexOf('|')+1));label.setTextColor(Color.WHITE);label.setTextSize(18);tile.addView(label);
            SurfaceView surface=new SurfaceView(this);
            surface.getHolder().addCallback(new SurfaceHolder.Callback(){
                public void surfaceCreated(SurfaceHolder h){s.surface(id,h.getSurface());}
                public void surfaceChanged(SurfaceHolder h,int f,int w,int ht){s.surface(id,h.getSurface());}
                public void surfaceDestroyed(SurfaceHolder h){s.surface(id,null);}
            });
            tile.addView(surface,new LinearLayout.LayoutParams(-1,dp(235)));s.views.put(id,tile);tiles.addView(tile);
        });
    }
    private void onNativePeerLeft(String id){
        Session s=active;if(s==null)return;
        runOnUiThread(()->{if(active==s){LinearLayout tile=s.views.remove(id);if(tile!=null)tiles.removeView(tile);}});
    }

    private final class Session{
        final Object lock=new Object();
        final AtomicBoolean closing=new AtomicBoolean(),mediaStarted=new AtomicBoolean();
        final Map<String,LinearLayout> views=new HashMap<>();
        final String room,name;final long epoch=System.nanoTime();
        volatile long handle;
        volatile boolean videoEnabled=true,audioEnabled=true,userLeft;
        volatile ImageReader imageReader;volatile CameraDevice camera;
        volatile CameraCaptureSession cameraSession;volatile HandlerThread cameraThread;volatile AudioRecord record;
        long lastVideo=-1000000;
        Session(String r,String n){room=r;name=n;}
        long now(){return Math.max(0,(System.nanoTime()-epoch)/1000);}
        void surface(String id,Surface s){synchronized(lock){if(handle!=0&&!closing.get())nativeSurface(handle,id,s);}}
        void startMedia(){
            if(!mediaStarted.compareAndSet(false,true))return;
            AudioManager audio=(AudioManager)getSystemService(Context.AUDIO_SERVICE);audio.setMode(AudioManager.MODE_IN_COMMUNICATION);audio.setSpeakerphoneOn(true);
            new Thread(this::captureAudio,"microphone").start();startCamera();
        }
        void startCamera(){
            try{
                CameraManager manager=(CameraManager)getSystemService(Context.CAMERA_SERVICE);String chosen=null;
                for(String id:manager.getCameraIdList()){
                    if(chosen==null)chosen=id;
                    Integer face=manager.getCameraCharacteristics(id).get(CameraCharacteristics.LENS_FACING);
                    if(face!=null&&face==CameraCharacteristics.LENS_FACING_FRONT){chosen=id;break;}
                }
                if(chosen==null)throw new IllegalStateException("No camera");
                CameraCharacteristics characteristics=manager.getCameraCharacteristics(chosen);
                Size[] sizes=characteristics.get(CameraCharacteristics.SCALER_STREAM_CONFIGURATION_MAP).getOutputSizes(ImageFormat.YUV_420_888);
                Size selected=null;long score=Long.MAX_VALUE;
                for(Size size:sizes){int w=size.getWidth(),h=size.getHeight();if(w%8!=0||h%8!=0||w>1920||h>1080)continue;long diff=Math.abs(w-640)*100L+Math.abs(h-480)*100L;if(diff<score){score=diff;selected=size;}}
                if(selected==null)throw new IllegalStateException("Camera has no compatible YUV size");
                final int w=selected.getWidth(),h=selected.getHeight();
                Integer o=characteristics.get(CameraCharacteristics.SENSOR_ORIENTATION);final int rotation=o==null?0:o;
                HandlerThread thread=new HandlerThread("Camera2");cameraThread=thread;thread.start();Handler handler=new Handler(thread.getLooper());
                ImageReader reader=ImageReader.newInstance(w,h,ImageFormat.YUV_420_888,3);imageReader=reader;
                reader.setOnImageAvailableListener(r->{
                    try(Image image=r.acquireLatestImage()){
                        if(image==null||closing.get()||!videoEnabled)return;
                        long pts=now();if(pts-lastVideo<60000)return;lastVideo=pts;
                        byte[] raw=toI420(image);int outW=w,outH=h;
                        if(rotation==90||rotation==180||rotation==270){raw=rotateI420(raw,w,h,rotation);if(rotation==90||rotation==270){outW=h;outH=w;}}
                        synchronized(lock){if(handle!=0&&!closing.get())nativeVideo(handle,raw,outW,outH,pts);}
                    }catch(Exception e){if(!closing.get())note(this,"Camera frame: "+e.getMessage());}
                },handler);
                final Range<Integer>[] ranges=characteristics.get(CameraCharacteristics.CONTROL_AE_AVAILABLE_TARGET_FPS_RANGES);
                manager.openCamera(chosen,new CameraDevice.StateCallback(){
                    public void onOpened(CameraDevice d){
                        if(closing.get()){d.close();return;}camera=d;
                        try{d.createCaptureSession(Collections.singletonList(reader.getSurface()),new CameraCaptureSession.StateCallback(){
                            public void onConfigured(CameraCaptureSession s){
                                if(closing.get()){s.close();return;}cameraSession=s;
                                try{CaptureRequest.Builder b=d.createCaptureRequest(CameraDevice.TEMPLATE_RECORD);b.addTarget(reader.getSurface());b.set(CaptureRequest.CONTROL_MODE,CameraMetadata.CONTROL_MODE_AUTO);
                                    Range<Integer> best=null;if(ranges!=null)for(Range<Integer> range:ranges)if(range.contains(15)&&(best==null||range.getUpper()<best.getUpper()))best=range;
                                    if(best!=null)b.set(CaptureRequest.CONTROL_AE_TARGET_FPS_RANGE,best);
                                    s.setRepeatingRequest(b.build(),null,handler);
                                    note(Session.this,"Camera capture active · "+w+"x"+h+" → GStreamer VP8");
                                }catch(Exception e){note(Session.this,"Camera capture: "+e.getMessage());}
                            }
                            public void onConfigureFailed(CameraCaptureSession s){note(Session.this,"Camera session configuration failed");}
                        },handler);}catch(Exception e){note(Session.this,"Camera: "+e.getMessage());}
                    }
                    public void onDisconnected(CameraDevice d){d.close();note(Session.this,"Camera disconnected");}
                    public void onError(CameraDevice d,int code){d.close();note(Session.this,"Camera error "+code);}
                },handler);
            }catch(Exception e){note(this,"Camera setup: "+e.getMessage());}
        }
        void captureAudio(){
            AudioRecord r=null;
            try{
                int min=AudioRecord.getMinBufferSize(16000,AudioFormat.CHANNEL_IN_MONO,AudioFormat.ENCODING_PCM_16BIT);
                r=new AudioRecord(MediaRecorder.AudioSource.VOICE_COMMUNICATION,16000,AudioFormat.CHANNEL_IN_MONO,AudioFormat.ENCODING_PCM_16BIT,Math.max(min,2560));record=r;
                if(r.getState()!=AudioRecord.STATE_INITIALIZED)throw new IllegalStateException("AudioRecord initialization failed");
                if(closing.get())return;r.startRecording();short[] samples=new short[320];int at=0;long pts=-1;
                while(!closing.get()){
                    int count=r.read(samples,at,320-at,AudioRecord.READ_BLOCKING);if(count<0)throw new IllegalStateException("AudioRecord "+count);
                    at+=count;if(at!=320)continue;at=0;if(pts<0)pts=Math.max(0,now()-20000);
                    if(audioEnabled){byte[] pcm=new byte[640];ByteBuffer bytes=ByteBuffer.wrap(pcm).order(ByteOrder.LITTLE_ENDIAN);for(short sample:samples)bytes.putShort(sample);
                        synchronized(lock){if(handle!=0&&!closing.get())nativeAudio(handle,pcm,pts);}}
                    pts+=20000;
                }
            }catch(Exception e){if(!closing.get())note(this,"Microphone: "+e.getMessage());}
            finally{record=null;if(r!=null){try{r.stop();}catch(Exception ignored){}r.release();}}
        }
        void stop(){
            if(!closing.compareAndSet(false,true))return;
            synchronized(lock){if(handle!=0)nativeStop(handle);}
            CameraCaptureSession cs=cameraSession;if(cs!=null)cs.close();CameraDevice d=camera;if(d!=null)d.close();
            ImageReader reader=imageReader;if(reader!=null)try{reader.close();}catch(Exception ignored){}
            HandlerThread t=cameraThread;if(t!=null)t.quitSafely();
            AudioRecord rec=record;if(rec!=null)try{rec.stop();}catch(Exception ignored){}
            AudioManager audio=(AudioManager)getSystemService(Context.AUDIO_SERVICE);audio.setMode(AudioManager.MODE_NORMAL);
        }
    }

    // Camera2 YUV_420_888 may have padded rows and interleaved chroma.
    private static byte[] toI420(Image image){
        int w=image.getWidth(),h=image.getHeight();byte[] raw=new byte[w*h*3/2];Image.Plane[] planes=image.getPlanes();
        copyPlane(planes[0],w,h,raw,0);copyPlane(planes[1],w/2,h/2,raw,w*h);copyPlane(planes[2],w/2,h/2,raw,w*h+w*h/4);return raw;
    }
    private static void copyPlane(Image.Plane plane,int w,int h,byte[] output,int start){
        ByteBuffer b=plane.getBuffer().duplicate();int base=b.position(),row=plane.getRowStride(),pixel=plane.getPixelStride();
        for(int y=0;y<h;y++){int p=base+y*row;if(pixel==1){b.position(p);b.get(output,start+y*w,w);}else for(int x=0;x<w;x++)output[start+y*w+x]=b.get(p+x*pixel);}
    }
    private static byte[] rotateI420(byte[] in,int w,int h,int angle){
        byte[] out=new byte[in.length];rotatePlane(in,out,0,w,h,angle);rotatePlane(in,out,w*h,w/2,h/2,angle);rotatePlane(in,out,w*h+w*h/4,w/2,h/2,angle);return out;
    }
    private static void rotatePlane(byte[] in,byte[] out,int base,int w,int h,int angle){
        for(int y=0;y<h;y++)for(int x=0;x<w;x++){
            int dst=angle==90?x*h+(h-1-y):angle==270?(w-1-x)*h+y:(h-1-y)*w+(w-1-x);
            out[base+dst]=in[base+y*w+x];
        }
    }
}
