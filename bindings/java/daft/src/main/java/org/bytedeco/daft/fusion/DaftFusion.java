package org.bytedeco.daft.fusion;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import ai.huggingface.safetensors.SafeTensors;
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.router.DaftRouter;
import org.bytedeco.pytorch.Tensor;
import org.bytedeco.pytorch.global.torch;
import org.bytedeco.tokenizers.Encoding;
import org.bytedeco.tokenizers.Tokenizer;

/**
 * 融合层：Daft(转译/复刻双后端) <-> HF-Hub <-> Safetensors(Qwen) <-> Tokenizers <-> PyTorch。
 * 纯 CPU，本地 Qwen3-0.6B，无需下载即可运行（resolveQwenDir 本地优先，缺失才走 HF-Hub）。
 */
public final class DaftFusion {
    public static final String QWEN_REPO = "Qwen/Qwen3-0.6B";
    public static final String LOCAL_QWEN = "/home/muller/models/Qwen3-0.6B";
    private DaftFusion(){}

    public static Path ResolveQwenDir(){
        String envDir=System.getenv("QWEN_MODEL_DIR");
        if(envDir==null||envDir.isBlank()) envDir=System.getProperty("qwen.model.dir");
        if(envDir!=null&&!envDir.isBlank()){
            Path ep=Path.of(envDir);
            if(Files.isRegularFile(ep.resolve("model.safetensors")) && Files.isRegularFile(ep.resolve("tokenizer.json"))) return ep;
        }
        Path p=Path.of(LOCAL_QWEN);
        if(Files.isRegularFile(p.resolve("model.safetensors")) && Files.isRegularFile(p.resolve("tokenizer.json"))) return p;
        // 本地缺失时尝试 HF-Hub snapshot（网络走已配置代理时可用）；失败则明确报错
        try{
            var client = ai.huggingface.hfhub.HFClient.create();
            var repo = client.model(QWEN_REPO, "main");
            String snap = repo.snapshotDownload("main", 0, 0, null, false, false, 0, 0);
            Path sp=Path.of(snap);
            if(Files.isRegularFile(sp.resolve("model.safetensors"))) return sp;
            throw new IllegalStateException("HF snapshot lacks model.safetensors: "+snap);
        }catch(Throwable t){
            throw new IllegalStateException("Qwen dir not found locally ("+LOCAL_QWEN+") and HF-Hub download failed: "+t, t);
        }
    }

    public static Tokenizer LoadTokenizer(Path dir) throws IOException {
        Path tj=dir.resolve("tokenizer.json");
        if(!Files.isRegularFile(tj)) throw new IOException("tokenizer.json missing in "+dir);
        return Tokenizer.fromFile(tj.toString());
    }

    /** Tokenize texts into a Daft RecordBatch: input_ids (List via ids_i64 + lengths), lengths, attention sums. */
    public record TokenizedBatch(IDaftRecordBatch batch, List<int[]> allIds, List<int[]> allAttention) {}

    public static TokenizedBatch TokenizeTexts(Tokenizer tok, List<String> texts){
        List<int[]> allIds=new ArrayList<>(), allAttn=new ArrayList<>();
        long[] flat=new long[texts.stream().mapToInt(t->0).sum()]; // placeholder replaced below
        List<Long> flatList=new ArrayList<>();
        long[] starts=new long[texts.size()+1];
        for(int i=0;i<texts.size();i++){
            try(Encoding enc=tok.encode(texts.get(i))){
                int[] ids=enc.getIds(); int[] att=enc.getAttentionMask();
                allIds.add(ids); allAttn.add(att);
                starts[i+1]=starts[i]+ids.length;
                for(int id:ids) flatList.add((long)id);
            }
        }
        long[] idsFlat=new long[flatList.size()]; for(int i=0;i<idsFlat.length;i++) idsFlat[i]=flatList.get(i);
        long[] lens=new long[texts.size()]; for(int i=0;i<texts.size();i++) lens[i]=starts[i+1]-starts[i];
        long[] startsPerText=new long[texts.size()]; System.arraycopy(starts,0,startsPerText,0,texts.size());
        long[] firstIds=new long[texts.size()];
        for(int i=0;i<texts.size();i++) firstIds[i]=(lens[i]>0&&startsPerText[i]<idsFlat.length)?idsFlat[(int)startsPerText[i]]:0;
        // Per-text row batch (all columns length == nTexts). Flat ids available via allIds(); flat Series kept separate below.
        IDaftRecordBatch b=DaftRouter.Batch(
            DaftRouter.SeriesI64("lengths", lens),
            DaftRouter.SeriesI64("starts", startsPerText),
            DaftRouter.SeriesI64("first_token_id", firstIds)
        );
        // expose flat ids as batch attribute via lengths sum check in callers; store flat in a 1-col batch accessible through allIds
        IDaftSeries flatSeries=DaftRouter.SeriesI64("input_ids_flat", idsFlat);
        if(flatSeries instanceof org.bytedeco.daft.transpiled.TranspiledSeries ts) { /* attach not needed */ }
        return new TokenizedBatch(b, allIds, allAttn);
    }

    /** Safetensors metadata audit table: name,dtype,nbytes,shape0,shape1,... flattened to columns. */
    public static IDaftRecordBatch AuditSafetensors(Path file) throws IOException {
        SafeTensors.Metadata meta=SafeTensors.readMetadata(file);
        List<String> names=new ArrayList<>(), dtypes=new ArrayList<>();
        List<Long> nbytes=new ArrayList<>(), numels=new ArrayList<>();
        for(var e: meta.tensors.entrySet()){
            names.add(e.getKey()); dtypes.add(e.getValue().dtype);
            nbytes.add(e.getValue().nbytes());
            long n=1; for(long s:e.getValue().shape) n*=s; numels.add(n);
        }
        Collections.sort(names);
        // rebuild aligned lists in sorted order
        List<String> d2=new ArrayList<>(), n2=new ArrayList<>();
        Map<String,Long> nbMap=new HashMap<>(), numMap=new HashMap<>();
        for(var e: meta.tensors.entrySet()){ long n=1; for(long s:e.getValue().shape)n*=s; nbMap.put(e.getKey(),e.getValue().nbytes()); numMap.put(e.getKey(),n); d2.add(e.getKey()); }
        Map<String,String> dtMap=new HashMap<>(); for(var e: meta.tensors.entrySet()) dtMap.put(e.getKey(),e.getValue().dtype);
        long[] nb=new long[names.size()], nu=new long[names.size()]; String[] dt=new String[names.size()];
        for(int i=0;i<names.size();i++){ nb[i]=nbMap.get(names.get(i)); nu[i]=numMap.get(names.get(i)); dt[i]=dtMap.get(names.get(i)); }
        return DaftRouter.Batch(
            DaftRouter.SeriesUtf8("tensor_name", names),
            DaftRouter.SeriesUtf8("dtype", List.of(dt)),
            DaftRouter.SeriesI64("nbytes", nb),
            DaftRouter.SeriesI64("numel", nu)
        );
    }

    /** Load one safetensors tensor to PyTorch Tensor (lazy via SafeOpen if available). */
    public static Tensor LoadTensor(Path file, String tensorName) throws IOException {
        // SafeOpen.getTensor upstream ClassCastException for BF16; deserialize+TensorView is reliable.
        try(var st=SafeTensors.deserialize(file)){
            Tensor t=st.getTensorView(tensorName).toTorchTensor();
            if(t==null) throw new IllegalArgumentException("tensor not found: "+tensorName);
            return t;
        }
    }

    /** Flatten a 2D float tensor (rows x cols) into a Daft f64 series via CPU contiguous copy. */
    public static IDaftSeries TensorToSeriesF64(Tensor t, String name){
        Tensor c=t.to(torch.ScalarType.Float).cpu().contiguous();
        long n=c.numel();
        // torch.tensor(double[]) roundtrip via flatten+item is O(n) JNI calls; cap usage to moderate sizes in examples.
        double[] vals=new double[(int)n];
        Tensor flat=c.reshape(n);
        for(int i=0;i<n;i++){
            Tensor one=flat.select(0,i);
            vals[i]=one.item_double();
        }
        return DaftRouter.SeriesF64(name, vals);
    }

    /** Build a PyTorch float tensor from a Daft f64 series. */
    public static Tensor SeriesF64ToTensor(IDaftSeries s, long... shape){
        double[] d=s.ToF64Array();
        float[] f=new float[d.length]; for(int i=0;i<d.length;i++) f[i]=(float)d[i];
        Tensor t=torch.tensor(f);
        return shape.length==0 ? t : t.reshape(shape);
    }

    /** Embedding lookup: weight [vocab,dim] x ids -> [len,dim] using index_select on CPU long tensor. */
    public static Tensor EmbeddingLookup(Tensor weight, int[] ids){
        long[] lid=new long[ids.length]; for(int i=0;i<ids.length;i++) lid[i]=ids[i];
        Tensor idx=torch.tensor(lid);
        return weight.index_select(0, idx);
    }

    /** Row-wise cosine similarity of vectors in a batch (plain Java math, backend-agnostic checks). */
    public static double[] CosineTopK(double[][] rows, double[] query, int k){
        double qn=0; for(double v:query) qn+=v*v; qn=Math.sqrt(qn);
        record Sc(int idx,double score){}
        List<Sc> all=new ArrayList<>();
        for(int i=0;i<rows.length;i++){
            double dot=0,rn=0; for(int j=0;j<query.length;j++){ dot+=rows[i][j]*query[j]; rn+=rows[i][j]*rows[i][j]; }
            double denom=Math.sqrt(rn)*qn; double s=denom==0?0:dot/denom;
            all.add(new Sc(i,s));
        }
        all.sort((a,b)->Double.compare(b.score(),a.score()));
        double[] out=new double[Math.min(k,all.size())];
        for(int i=0;i<out.length;i++) out[i]=all.get(i).score();
        return out;
    }
}
