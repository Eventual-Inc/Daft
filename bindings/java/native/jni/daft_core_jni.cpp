
#include <jni.h>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>
extern "C" {
char* nb_daft_version(); char* nb_daft_last_error(); void nb_daft_free_string(char*);
char* nb_daft_core_probe();
void* nb_daft_series_new_i64(const char*, const int64_t*, int);
void* nb_daft_series_new_u64(const char*, const uint64_t*, int);
void* nb_daft_series_new_f64(const char*, const double*, int);
void* nb_daft_series_new_bool(const char*, const int*, int);
void* nb_daft_series_new_utf8(const char*, const char*);
void nb_daft_series_delete(void*); int nb_daft_series_len(void*);
char* nb_daft_series_name(void*); char* nb_daft_series_dtype(void*);
void* nb_daft_series_rename(void*, const char*); void* nb_daft_series_cast(void*, const char*);
void* nb_daft_series_utf8_length_bytes(void*);
int nb_daft_series_i64_copy(void*, int64_t*, int); int nb_daft_series_u64_copy(void*, uint64_t*, int);
int nb_daft_series_f64_copy(void*, double*, int); int nb_daft_series_bool_copy(void*, int*, int);
char* nb_daft_series_utf8_join(void*);
int nb_daft_series_first_i64(void*, int64_t*); int nb_daft_series_first_f64(void*, double*);
void* nb_daft_series_sum(void*); void* nb_daft_series_mean(void*); void* nb_daft_series_min(void*); void* nb_daft_series_max(void*); void* nb_daft_series_count(void*);
void* nb_daft_series_binary(void*, void*, const char*);
int nb_daft_series_argsort(void*, int, int, uint64_t*, int);
void* nb_daft_series_take(void*, const uint64_t*, int); void* nb_daft_series_concat(void*, void*);
void* nb_daft_expr_col(const char*); void* nb_daft_expr_lit_i64(int64_t); void* nb_daft_expr_lit_f64(double); void* nb_daft_expr_lit_utf8(const char*); void* nb_daft_expr_lit_bool(int);
void* nb_daft_expr_binary(void*, const char*, void*); void* nb_daft_expr_alias(void*, const char*); void* nb_daft_expr_utf8_length_bytes(void*);
char* nb_daft_expr_to_string(void*); void nb_daft_expr_delete(void*);
void* nb_daft_batch_from_series(void* const*, int); void nb_daft_batch_delete(void*);
int nb_daft_batch_len(void*); int nb_daft_batch_num_columns(void*); char* nb_daft_batch_schema_json(void*);
void* nb_daft_batch_column(void*, int); void* nb_daft_batch_head(void*, int); void* nb_daft_batch_slice(void*, int, int);
void* nb_daft_batch_take(void*, const uint64_t*, int); void* nb_daft_batch_concat(void*, void*);
void* nb_daft_batch_eval(void*, void*); void* nb_daft_batch_filter(void*, void*); void* nb_daft_batch_mask_filter(void*, void*);
void* nb_daft_batch_sample(void*, int, int64_t); int64_t nb_daft_batch_size_bytes(void*);
unsigned char* nb_daft_batch_to_ipc(void*, int*); void nb_daft_free_bytes(unsigned char*, int);
void* nb_daft_batch_from_ipc(const unsigned char*, int); void* nb_daft_batch_read_csv(const char*);
void* nb_daft_micro_from_batch(void*); void nb_daft_micro_delete(void*); int nb_daft_micro_len(void*);
int nb_daft_micro_num_batches(void*); char* nb_daft_micro_schema_json(void*); void* nb_daft_micro_batch(void*, int);
void* nb_daft_micro_concat_or_get(void*); void* nb_daft_micro_read_csv(const char*);
}
static std::string js(JNIEnv* e, jstring s){ if(!s) return ""; const char* c=e->GetStringUTFChars(s,nullptr); std::string r=c?c:""; if(c) e->ReleaseStringUTFChars(s,c); return r; }
static jstring ret(JNIEnv* e, char* p){ if(!p) return e->NewStringUTF(""); jstring s=e->NewStringUTF(p); nb_daft_free_string(p); return s; }
static jlong P(void* p){ return (jlong)(intptr_t)p; }
static void* V(jlong p){ return (void*)(intptr_t)p; }
#define S2(s) std::string(s).c_str()
extern "C" {
JNIEXPORT jstring JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_NbVersion(JNIEnv* e,jobject){ return ret(e,nb_daft_version()); }
JNIEXPORT jstring JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_NbLastError(JNIEnv* e,jobject){ return ret(e,nb_daft_last_error()); }
JNIEXPORT void JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_NbFreeString(JNIEnv*,jobject,jlong p){ nb_daft_free_string((char*)(intptr_t)p); }
JNIEXPORT jstring JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_NbCoreProbe(JNIEnv* e,jobject){ return ret(e,nb_daft_core_probe()); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesNewI64(JNIEnv* e,jobject,jstring n,jlongArray a){ std::string s=js(e,n); jsize m=a?e->GetArrayLength(a):0; std::vector<int64_t> v(m); if(m) e->GetLongArrayRegion(a,0,m,v.data()); return P(nb_daft_series_new_i64(s.c_str(),v.data(),m)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesNewU64(JNIEnv* e,jobject,jstring n,jlongArray a){ std::string s=js(e,n); jsize m=a?e->GetArrayLength(a):0; std::vector<uint64_t> v(m); if(m) e->GetLongArrayRegion(a,0,m,(jlong*)v.data()); return P(nb_daft_series_new_u64(s.c_str(),v.data(),m)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesNewF64(JNIEnv* e,jobject,jstring n,jdoubleArray a){ std::string s=js(e,n); jsize m=a?e->GetArrayLength(a):0; std::vector<double> v(m); if(m) e->GetDoubleArrayRegion(a,0,m,v.data()); return P(nb_daft_series_new_f64(s.c_str(),v.data(),m)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesNewBool(JNIEnv* e,jobject,jstring n,jintArray a){ std::string s=js(e,n); jsize m=a?e->GetArrayLength(a):0; std::vector<int> v(m); if(m) e->GetIntArrayRegion(a,0,m,v.data()); return P(nb_daft_series_new_bool(s.c_str(),v.data(),m)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesNewUtf8(JNIEnv* e,jobject,jstring n,jstring j){ std::string s=js(e,n),t=js(e,j); return P(nb_daft_series_new_utf8(s.c_str(),t.c_str())); }
JNIEXPORT void JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesDelete(JNIEnv*,jobject,jlong p){ nb_daft_series_delete(V(p)); }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesLen(JNIEnv*,jobject,jlong p){ return nb_daft_series_len(V(p)); }
JNIEXPORT jstring JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesName(JNIEnv* e,jobject,jlong p){ return ret(e,nb_daft_series_name(V(p))); }
JNIEXPORT jstring JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesDtype(JNIEnv* e,jobject,jlong p){ return ret(e,nb_daft_series_dtype(V(p))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesRename(JNIEnv* e,jobject,jlong p,jstring n){ std::string s=js(e,n); return P(nb_daft_series_rename(V(p),s.c_str())); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesCast(JNIEnv* e,jobject,jlong p,jstring n){ std::string s=js(e,n); return P(nb_daft_series_cast(V(p),s.c_str())); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesUtf8LengthBytes(JNIEnv*,jobject,jlong p){ return P(nb_daft_series_utf8_length_bytes(V(p))); }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesI64Copy(JNIEnv* e,jobject,jlong p,jlongArray a){ jsize m=e->GetArrayLength(a); std::vector<int64_t> v(m); int n=nb_daft_series_i64_copy(V(p),v.data(),m); if(n>0) e->SetLongArrayRegion(a,0,n,v.data()); return n; }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesU64Copy(JNIEnv* e,jobject,jlong p,jlongArray a){ jsize m=e->GetArrayLength(a); std::vector<uint64_t> v(m); int n=nb_daft_series_u64_copy(V(p),v.data(),m); if(n>0) e->SetLongArrayRegion(a,0,n,(jlong*)v.data()); return n; }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesF64Copy(JNIEnv* e,jobject,jlong p,jdoubleArray a){ jsize m=e->GetArrayLength(a); std::vector<double> v(m); int n=nb_daft_series_f64_copy(V(p),v.data(),m); if(n>0) e->SetDoubleArrayRegion(a,0,n,v.data()); return n; }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesBoolCopy(JNIEnv* e,jobject,jlong p,jintArray a){ jsize m=e->GetArrayLength(a); std::vector<int> v(m); int n=nb_daft_series_bool_copy(V(p),v.data(),m); if(n>0) e->SetIntArrayRegion(a,0,n,v.data()); return n; }
JNIEXPORT jstring JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesUtf8Join(JNIEnv* e,jobject,jlong p){ return ret(e,nb_daft_series_utf8_join(V(p))); }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesFirstI64(JNIEnv* e,jobject,jlong p,jlongArray a){ int64_t v=0; int r=nb_daft_series_first_i64(V(p),&v); if(r==0&&a&&e->GetArrayLength(a)>0) e->SetLongArrayRegion(a,0,1,&v); return r; }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesFirstF64(JNIEnv* e,jobject,jlong p,jdoubleArray a){ double v=0; int r=nb_daft_series_first_f64(V(p),&v); if(r==0&&a&&e->GetArrayLength(a)>0) e->SetDoubleArrayRegion(a,0,1,&v); return r; }
#define AGG(name,fn) JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_##name(JNIEnv*,jobject,jlong p){ return P(fn(V(p))); }
AGG(SeriesSum,nb_daft_series_sum) AGG(SeriesMean,nb_daft_series_mean) AGG(SeriesMin,nb_daft_series_min) AGG(SeriesMax,nb_daft_series_max) AGG(SeriesCount,nb_daft_series_count)
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesBinary(JNIEnv* e,jobject,jlong p,jlong q,jstring op){ std::string s=js(e,op); return P(nb_daft_series_binary(V(p),V(q),s.c_str())); }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesArgsort(JNIEnv* e,jobject,jlong p,jint d,jint nf,jlongArray a){ jsize m=e->GetArrayLength(a); std::vector<uint64_t> v(m); int n=nb_daft_series_argsort(V(p),d,nf,v.data(),m); if(n>0) e->SetLongArrayRegion(a,0,n,(jlong*)v.data()); return n; }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesTake(JNIEnv* e,jobject,jlong p,jlongArray a){ jsize m=a?e->GetArrayLength(a):0; std::vector<uint64_t> v(m); if(m) e->GetLongArrayRegion(a,0,m,(jlong*)v.data()); return P(nb_daft_series_take(V(p),v.data(),m)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_SeriesConcat(JNIEnv*,jobject,jlong p,jlong q){ return P(nb_daft_series_concat(V(p),V(q))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprCol(JNIEnv* e,jobject,jstring n){ std::string s=js(e,n); return P(nb_daft_expr_col(s.c_str())); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprLitI64(JNIEnv*,jobject,jlong v){ return P(nb_daft_expr_lit_i64(v)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprLitF64(JNIEnv*,jobject,jdouble v){ return P(nb_daft_expr_lit_f64(v)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprLitUtf8(JNIEnv* e,jobject,jstring s){ std::string t=js(e,s); return P(nb_daft_expr_lit_utf8(t.c_str())); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprLitBool(JNIEnv*,jobject,jint v){ return P(nb_daft_expr_lit_bool(v)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprBinary(JNIEnv* e,jobject,jlong l,jstring op,jlong r){ std::string s=js(e,op); return P(nb_daft_expr_binary(V(l),s.c_str(),V(r))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprAlias(JNIEnv* e,jobject,jlong p,jstring n){ std::string s=js(e,n); return P(nb_daft_expr_alias(V(p),s.c_str())); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprUtf8LengthBytes(JNIEnv*,jobject,jlong p){ return P(nb_daft_expr_utf8_length_bytes(V(p))); }
JNIEXPORT jstring JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprToString(JNIEnv* e,jobject,jlong p){ return ret(e,nb_daft_expr_to_string(V(p))); }
JNIEXPORT void JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_ExprDelete(JNIEnv*,jobject,jlong p){ nb_daft_expr_delete(V(p)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchFromSeries(JNIEnv* e,jobject,jlongArray a){ jsize m=a?e->GetArrayLength(a):0; std::vector<jlong> v(m); if(m) e->GetLongArrayRegion(a,0,m,v.data()); std::vector<void*> ps(m); for(int i=0;i<m;i++) ps[i]=V(v[i]); return P(nb_daft_batch_from_series(ps.data(),m)); }
JNIEXPORT void JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchDelete(JNIEnv*,jobject,jlong p){ nb_daft_batch_delete(V(p)); }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchLen(JNIEnv*,jobject,jlong p){ return nb_daft_batch_len(V(p)); }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchNumColumns(JNIEnv*,jobject,jlong p){ return nb_daft_batch_num_columns(V(p)); }
JNIEXPORT jstring JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchSchemaJson(JNIEnv* e,jobject,jlong p){ return ret(e,nb_daft_batch_schema_json(V(p))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchColumn(JNIEnv*,jobject,jlong p,jint i){ return P(nb_daft_batch_column(V(p),i)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchHead(JNIEnv*,jobject,jlong p,jint n){ return P(nb_daft_batch_head(V(p),n)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchSlice(JNIEnv*,jobject,jlong p,jint a,jint b){ return P(nb_daft_batch_slice(V(p),a,b)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchTake(JNIEnv* e,jobject,jlong p,jlongArray a){ jsize m=a?e->GetArrayLength(a):0; std::vector<uint64_t> v(m); if(m) e->GetLongArrayRegion(a,0,m,(jlong*)v.data()); return P(nb_daft_batch_take(V(p),v.data(),m)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchConcat(JNIEnv*,jobject,jlong p,jlong q){ return P(nb_daft_batch_concat(V(p),V(q))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchEval(JNIEnv*,jobject,jlong p,jlong x){ return P(nb_daft_batch_eval(V(p),V(x))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchFilter(JNIEnv* e,jobject,jlong p,jlong x){ return P(nb_daft_batch_filter(V(p),V(x))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchMaskFilter(JNIEnv*,jobject,jlong p,jlong x){ return P(nb_daft_batch_mask_filter(V(p),V(x))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchSample(JNIEnv*,jobject,jlong p,jint n,jlong s){ return P(nb_daft_batch_sample(V(p),n,s)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchSizeBytes(JNIEnv*,jobject,jlong p){ return nb_daft_batch_size_bytes(V(p)); }
JNIEXPORT jbyteArray JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchToIpc(JNIEnv* e,jobject,jlong p){ int n=0; auto* d=nb_daft_batch_to_ipc(V(p),&n); if(!d||n<=0) return e->NewByteArray(0); jbyteArray a=e->NewByteArray(n); e->SetByteArrayRegion(a,0,n,(jbyte*)d); nb_daft_free_bytes(d,n); return a; }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchFromIpc(JNIEnv* e,jobject,jbyteArray a){ jsize m=a?e->GetArrayLength(a):0; std::vector<unsigned char> v(m); if(m) e->GetByteArrayRegion(a,0,m,(jbyte*)v.data()); return P(nb_daft_batch_from_ipc(v.data(),m)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_BatchReadCsv(JNIEnv* e,jobject,jstring p){ std::string s=js(e,p); return P(nb_daft_batch_read_csv(s.c_str())); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_MicroFromBatch(JNIEnv*,jobject,jlong p){ return P(nb_daft_micro_from_batch(V(p))); }
JNIEXPORT void JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_MicroDelete(JNIEnv*,jobject,jlong p){ nb_daft_micro_delete(V(p)); }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_MicroLen(JNIEnv*,jobject,jlong p){ return nb_daft_micro_len(V(p)); }
JNIEXPORT jint JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_MicroNumBatches(JNIEnv*,jobject,jlong p){ return nb_daft_micro_num_batches(V(p)); }
JNIEXPORT jstring JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_MicroSchemaJson(JNIEnv* e,jobject,jlong p){ return ret(e,nb_daft_micro_schema_json(V(p))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_MicroBatch(JNIEnv*,jobject,jlong p,jint i){ return P(nb_daft_micro_batch(V(p),i)); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_MicroConcatOrGet(JNIEnv*,jobject,jlong p){ return P(nb_daft_micro_concat_or_get(V(p))); }
JNIEXPORT jlong JNICALL Java_org_bytedeco_daft_generated_NativeDaftCoreJNI_MicroReadCsv(JNIEnv* e,jobject,jstring p){ std::string s=js(e,p); return P(nb_daft_micro_read_csv(s.c_str())); }
}
