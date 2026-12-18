LOCAL_PATH := $(call my-dir)

ifndef GSTREAMER_ROOT_ANDROID
$(error GSTREAMER_ROOT_ANDROID is not defined)
endif
ifndef RDKAFKA_ROOT_ANDROID
$(error RDKAFKA_ROOT_ANDROID is not defined)
endif

ifeq ($(TARGET_ARCH_ABI),arm64-v8a)
GSTREAMER_ROOT := $(GSTREAMER_ROOT_ANDROID)/arm64
else ifeq ($(TARGET_ARCH_ABI),x86_64)
GSTREAMER_ROOT := $(GSTREAMER_ROOT_ANDROID)/x86_64
else
$(error Unsupported ABI $(TARGET_ARCH_ABI))
endif

include $(CLEAR_VARS)
LOCAL_MODULE := rdkafka_prebuilt
LOCAL_SRC_FILES := $(RDKAFKA_ROOT_ANDROID)/$(TARGET_ARCH_ABI)/lib/librdkafka.a
LOCAL_EXPORT_C_INCLUDES := $(RDKAFKA_ROOT_ANDROID)/$(TARGET_ARCH_ABI)/include
include $(PREBUILT_STATIC_LIBRARY)

include $(CLEAR_VARS)
LOCAL_MODULE := kafka_conference
LOCAL_SRC_FILES := conference.c
LOCAL_CFLAGS := -std=c99 -Wall -Wextra
LOCAL_STATIC_LIBRARIES := rdkafka_prebuilt
LOCAL_SHARED_LIBRARIES := gstreamer_android
LOCAL_LDLIBS := -landroid -llog -ldl -lm -lz
include $(BUILD_SHARED_LIBRARY)

GSTREAMER_NDK_BUILD_PATH := $(GSTREAMER_ROOT)/share/gst-android/ndk-build/
override GSTREAMER_BUILD_DIR := $(abspath $(LOCAL_PATH)/../../../gst-android-build)/$(TARGET_ARCH_ABI)
# GStreamer uses a custom linker command; explicitly ensure 16 KiB ELF alignment.
override GSTREAMER_LD = -fuse-ld=lld$(EXE_SUFFIX) -Wl,-soname,lib$(GSTREAMER_ANDROID_MODULE_NAME).so -Wl,-z,max-page-size=16384 $(if $(filter x86_64,$(TARGET_ARCH_ABI)),-Wl$(comma)-Bsymbolic)
comma := ,
include $(GSTREAMER_NDK_BUILD_PATH)/plugins.mk
GSTREAMER_PLUGINS := coreelements app rtp rtpmanager vpx videoconvertscale videorate audioconvert audioresample opensles opengl
GSTREAMER_EXTRA_DEPS := gstreamer-video-1.0 gstreamer-app-1.0 gstreamer-audio-1.0
include $(GSTREAMER_NDK_BUILD_PATH)/gstreamer-1.0.mk
