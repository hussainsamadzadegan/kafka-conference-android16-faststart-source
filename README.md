# Kafka Conference for Android

Android Studio source for `kafka-conference-android16-faststart.apk`, version
1.2 (version code 3), application ID `com.example.kafkaconference.gst.jb10`.
The app targets Android 16 (API 36). The APK contains ARM64 native libraries.

- `app/src/main/java/com/example/kafkaconference/gst/MainActivity.java`
  implements the UI, Camera2 capture, AudioRecord, and remote SurfaceViews.
- `app/src/main/jni/conference.c` implements librdkafka, the GStreamer capture
  and playback pipelines, and the JNI entry points.
- `app/src/main/jni/Android.mk` links GStreamer and librdkafka. The Gradle
  files configure the Android app and invoke ndk-build.

The app writes sender PTS to the eight-byte big-endian Kafka header `pts-us`.
On receive it maps the sender's PTS to local GStreamer running time and
sets `GST_BUFFER_PTS` before pushing each buffer into `appsrc` with
`do-timestamp=false`. Both RTP receive pipelines use `latency=10000`,
`faststart-min-packets=3`, and playback sinks with `sync=false`.

## Build

Open the extracted project directory in Android Studio. Install Android SDK
36, Android Build Tools 36.0.0, NDK r27c (27.2.12479018), and configure a
JDK 17+ with Gradle 8.13. The Android Gradle Plugin version is 8.13.2.
Native dependencies are GStreamer Android Universal 1.26.10 and librdkafka
2.15.0. The archive includes the app source and assets. Download or build
these native dependencies separately.

Use a Bash shell with CMake and Ninja to build the ARM64 librdkafka for the
local PLAINTEXT conference broker. All paths refer to tools for the build
host.

```bash
bash tools/build-rdkafka.sh /path/to/ndk/27.2.12479018 /path/to/librdkafka-2.15.0 /path/to/rdkafka-android
```

Set `GSTREAMER_ROOT_ANDROID` to the unpacked GStreamer Universal directory
containing `arm64`. Set `RDKAFKA_ROOT_ANDROID` to the destination above,
which contains `arm64-v8a/lib/librdkafka.a`. You may instead pass both paths
to Gradle from the project directory.

```powershell
gradle "-PgstAndroidRoot=C:/deps/gstreamer-android" "-PrdkafkaAndroidRoot=C:/deps/rdkafka-android" assembleDebug
```

The new APK is `app/build/outputs/apk/debug/app-debug.apk`. Gradle signs it
with your development key. Android can update an installed package only if
the signing key matches. To install alongside a differently signed build,
give your local build a different `applicationId` in `app/build.gradle`
and leave the Java namespace and JNI names as supplied.
"# IWA-conference-pts-faststart" 
