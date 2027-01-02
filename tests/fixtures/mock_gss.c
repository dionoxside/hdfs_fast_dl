/* Test-only GSS fixture. Never use this library with HDFS or in production. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef struct { size_t length; void *value; } buffer;
uint32_t gss_import_name(uint32_t *minor, void *name, void *oid, void **out) {
    (void)name; (void)oid; *minor=0; *out=malloc(1); return *out?0:1u<<16;
}
uint32_t gss_init_sec_context(uint32_t *minor, void *cred, void **ctx, void *target,
    void *mech, uint32_t flags,uint32_t time, void *bindings, void *input, void **actual,
    buffer *out,uint32_t *ret_flags,uint32_t *time_rec) {
    (void)cred;(void)target;(void)mech;(void)flags;(void)time;(void)bindings;(void)input;(void)actual;(void)ret_flags;(void)time_rec;
    *minor=0; *ctx=malloc(1); out->length=12;out->value=malloc(12);
    if(!*ctx||!out->value)return 1u<<16;
    memcpy(out->value,"test-fixture",12); return 0;
}
uint32_t gss_release_buffer(uint32_t *minor,buffer *buf){*minor=0;free(buf->value);buf->value=NULL;buf->length=0;return 0;}
uint32_t gss_release_name(uint32_t *minor,void **name){*minor=0;free(*name);*name=NULL;return 0;}
uint32_t gss_delete_sec_context(uint32_t *minor,void **ctx,buffer *out){(void)out;*minor=0;free(*ctx);*ctx=NULL;return 0;}
