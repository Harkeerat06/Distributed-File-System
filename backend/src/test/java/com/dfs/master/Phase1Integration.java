package com.dfs.master;

import com.google.gson.*;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;
import java.util.regex.Pattern;
import java.util.stream.*;

/** Standalone Phase 1 regression suite. Stop any running DFS before executing. */
public final class Phase1Integration {
    private static final int CHUNK = 1048576;
    private static final int HTTP = Integer.parseInt(System.getenv().getOrDefault("DFS_TEST_HTTP_PORT", "8080"));
    private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private static final List<Process> processes = new ArrayList<>();
    private static final List<FakeNode> nodes = new ArrayList<>();
    private static Path root, log;
    private record Response(int code, byte[] body) {}
    private interface Condition { boolean test() throws Exception; }
    private static void check(boolean ok, String message) { if (!ok) throw new AssertionError(message); }
    private static void pass(String message) { System.out.println("PASS: " + message); }
    private static byte[] bytes(String s) { return s.getBytes(StandardCharsets.UTF_8); }
    private static byte[] payload(byte a, int n, byte b, int m) { byte[] data = new byte[n+m]; Arrays.fill(data,0,n,a); Arrays.fill(data,n,n+m,b); return data; }
    private static Response request(String path, byte[] data) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+HTTP+path)).timeout(Duration.ofSeconds(40));
        if (data == null) builder.GET(); else builder.POST(HttpRequest.BodyPublishers.ofByteArray(data));
        var response = CLIENT.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
        return new Response(response.statusCode(), response.body());
    }
    private static void upload(String name, byte[] data, int expected) throws Exception {
        Response r = request("/upload?filename="+name,data);
        check(r.code == expected, "Upload "+name+": expected "+expected+", got "+r.code);
    }
    private static void download(String name, byte[] expected) throws Exception {
        Response r = request("/download?filename="+name,null);
        check(r.code == 200 && Arrays.equals(r.body,expected), "Download mismatch: "+name);
    }
    private static JsonObject status() throws Exception {
        Response r = request("/status",null); check(r.code==200,"Status failed");
        return JsonParser.parseString(new String(r.body,StandardCharsets.UTF_8)).getAsJsonObject();
    }
    private static Set<String> strings(JsonArray array) { Set<String> result = new HashSet<>(); for (JsonElement e:array) result.add(e.getAsString()); return result; }
    private static Set<String> active() throws Exception { return strings(status().getAsJsonArray("activeNodes")); }
    private static JsonObject file(String name) throws Exception {
        for (JsonElement e:status().getAsJsonArray("files")) { JsonObject f=e.getAsJsonObject(); if (name.equals(f.get("filename").getAsString())) return f; }
        return null;
    }
    private static JsonObject requiredFile(String name) throws Exception { JsonObject f=file(name); check(f!=null,"Missing file: "+name); return f; }
    private static JsonObject firstChunk(String name) throws Exception { return requiredFile(name).getAsJsonArray("chunks").get(0).getAsJsonObject(); }
    private static Set<String> locations(JsonObject chunk) { return strings(chunk.getAsJsonArray("nodes")); }
    private static Path storage(int port) { return root.resolve("storage_sim").resolve("node_"+port); }
    private static Path chunkPath(int port,String id) { return storage(port).resolve(id+".chunk"); }
    private static Set<Path> chunkFiles(int port) throws IOException { try(var s=Files.list(storage(port))) { return s.filter(p->p.getFileName().toString().endsWith(".chunk")).collect(Collectors.toSet()); } }
    private static void waitFor(Condition condition,String message) throws Exception {
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(20);
        while(System.nanoTime()<deadline) { try { if(condition.test()) return; } catch(IOException ignored) {} Thread.sleep(100); }
        throw new AssertionError(message);
    }
    private static void probePorts() throws IOException {
        for(int port:new HashSet<>(Arrays.asList(HTTP,9000,9001,9002,9003,9004,9011,9012,9013))) {
            try(Socket s=new Socket()) { s.connect(new InetSocketAddress("127.0.0.1",port),300); throw new IllegalStateException("Port "+port+" is in use; stop existing DFS first"); } catch(ConnectException ignored) {}
            try(ServerSocket s=new ServerSocket()) { s.setReuseAddress(true); s.bind(new InetSocketAddress(port)); } catch(IOException e) { throw new IOException("Port "+port+" unavailable; stop existing DFS first",e); }
        }
    }
    private static Process launch(String main,String... args) throws IOException {
        String cp=Arrays.stream(System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))).map(p->Path.of(p).toAbsolutePath().normalize().toString()).collect(Collectors.joining(File.pathSeparator));
        String exe=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        List<String> command=new ArrayList<>(List.of(exe,"-cp",cp,main)); command.addAll(Arrays.asList(args));
        Process p=new ProcessBuilder(command).directory(root.toFile()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start(); processes.add(p); return p;
    }
    private static void stopCluster() throws InterruptedException {
        for(FakeNode n:nodes) n.close(); nodes.clear();
        for(int i=processes.size()-1;i>=0;i--) { Process p=processes.get(i); if(p.isAlive()) { p.destroy(); if(!p.waitFor(5,TimeUnit.SECONDS)) { p.destroyForcibly(); p.waitFor(); } } } processes.clear();
    }
    private static Socket connect(int port) throws IOException { Socket s=new Socket(); s.connect(new InetSocketAddress("127.0.0.1",port),5000); s.setSoTimeout(5000); return s; }
    private static int command(int port,String cmd,String id,Integer length,byte[] data,boolean readInt) throws IOException {
        try(Socket s=connect(port)) { DataOutputStream out=new DataOutputStream(s.getOutputStream()); out.writeUTF(cmd); out.writeUTF(id); if(length!=null) out.writeInt(length); if(data!=null) out.write(data); out.flush(); DataInputStream in=new DataInputStream(s.getInputStream()); return readInt?in.readInt():in.readUnsignedByte(); }
    }
    private static final class FakeNode implements AutoCloseable {
        final int port; final ServerSocket server; final Socket heartbeat;
        final Map<String,byte[]> chunks=new ConcurrentHashMap<>();
        volatile Integer rejectAfter, loseAckAfter; volatile int stores; volatile boolean stopped;
        FakeNode(int port,Integer rejectAfter,Integer loseAckAfter) throws IOException {
            this.port=port; this.rejectAfter=rejectAfter; this.loseAckAfter=loseAckAfter;
            server=new ServerSocket(); server.setReuseAddress(true); server.bind(new InetSocketAddress("127.0.0.1",port));
            try { heartbeat=connect(9000); } catch(IOException e) { server.close(); throw e; }
            try { beat(); } catch(IOException e) { close(); throw e; }
            daemon(this::serve); daemon(()->{ while(!stopped) { try { Thread.sleep(4000); if(!stopped) beat(); } catch(IOException|InterruptedException e) { return; } } });
        }
        private void daemon(Runnable r) { Thread t=new Thread(r); t.setDaemon(true); t.start(); }
        private void beat() throws IOException { heartbeat.getOutputStream().write(bytes("HEARTBEAT "+port+"\n")); heartbeat.getOutputStream().flush(); }
        private void serve() { while(!stopped) { try(Socket s=server.accept()) { s.setSoTimeout(5000); DataInputStream in=new DataInputStream(s.getInputStream()); DataOutputStream out=new DataOutputStream(s.getOutputStream()); String cmd=in.readUTF(), id=in.readUTF();
            switch(cmd) { case "STORE": int len=in.readInt(); if(len<0||len>CHUNK) { out.writeByte(0); break; } byte[] data=new byte[len]; in.readFully(data); stores++; if(rejectAfter!=null&&stores>rejectAfter) out.writeByte(0); else { chunks.put(id,data); if(loseAckAfter!=null&&stores>loseAckAfter) continue; out.writeByte(1); } break;
                case "DELETE": chunks.remove(id); out.writeByte(1); break;
                case "READ": byte[] value=chunks.get(id); out.writeInt(value==null?-1:value.length); if(value!=null) out.write(value); break;
                default: break; } out.flush();
            } catch(IOException e) { if(stopped) return; } } }
        public void close() { stopped=true; try { server.close(); } catch(IOException ignored) {} try { heartbeat.close(); } catch(IOException ignored) {} }
    }
    private static FakeNode fake(int port,Integer reject,Integer lost) throws IOException { FakeNode n=new FakeNode(port,reject,lost); nodes.add(n); return n; }
    private static Map<String,String> snapshot(FakeNode n) { Map<String,String> result=new HashMap<>(); n.chunks.forEach((k,v)->result.put(k,Base64.getEncoder().encodeToString(v))); return result; }
    private static void run() throws Exception {
        launch("com.dfs.master.MasterNode"); waitFor(()->request("/status",null).code==200,"Master did not start");
        upload("zero.bin",bytes("x"),503); pass("zero nodes rejected");
        for(int port:new int[]{9001,9002,9003}) {
            launch("com.dfs.datanode.DataNode",Integer.toString(port)); waitFor(()->active().contains("localhost:"+port),"Node not registered: "+port); Thread.sleep(250);
            if(port==9001) { upload("one.bin",bytes("x"),503); pass("one node rejected"); }
            if(port==9002) { byte[] data=payload((byte)'A',CHUNK,(byte)'B',42); upload("two.bin",data,200); JsonArray chunks=requiredFile("two.bin").getAsJsonArray("chunks"); check(chunks.size()==2,"Expected two chunks"); int index=0;
                for(JsonElement e:chunks) { JsonObject c=e.getAsJsonObject(); check(locations(c).size()==2,"Expected two replicas"); byte[] expected=Arrays.copyOfRange(data,index*CHUNK,Math.min(data.length,(index+1)*CHUNK)); index++; for(String node:locations(c)) check(Arrays.equals(Files.readAllBytes(chunkPath(Integer.parseInt(node.split(":")[1]),c.get("id").getAsString())),expected),"Physical chunk mismatch"); }
                download("two.bin",data); pass("two replicas per chunk and byte-identical download"); }
        }
        upload("three.bin",bytes("three"),200); JsonObject c=firstChunk("three.bin"); check(locations(c).size()==3,"Expected three replicas"); for(int port:new int[]{9001,9002,9003}) check(Arrays.equals(Files.readAllBytes(chunkPath(port,c.get("id").getAsString())),bytes("three")),"Three-replica bytes mismatch"); pass("three replicas when three nodes are healthy");
        String id=UUID.randomUUID().toString(); Path bad=chunkPath(9001,id);
        check(command(9001,"STORE",id,-1,null,false)==0,"Negative STORE accepted"); check(!Files.exists(bad),"Invalid chunk created");
        try(Socket s=connect(9001)) { DataOutputStream out=new DataOutputStream(s.getOutputStream()); out.writeUTF("STORE"); out.writeUTF(id); out.writeInt(10); out.write(bytes("abc")); out.flush(); }
        check(command(9001,"READ",id,null,null,true)==-1,"Partial chunk readable");
        Files.createDirectory(bad); check(command(9001,"STORE",id,1,bytes("x"),false)==0,"STORE replaced directory"); check(command(9001,"DELETE",id,null,null,false)==0,"DELETE accepted directory"); check(Files.isDirectory(bad),"Directory deleted"); Files.delete(bad);
        try(var s=Files.list(bad.getParent())) { check(s.noneMatch(p->p.toString().endsWith(".tmp")),"Temporary chunk leaked"); } pass("invalid and interrupted STORE, safe cleanup and listener survival");
        upload("empty.bin",new byte[0],200); download("empty.bin",new byte[0]); pass("empty file behavior preserved");
        for(int port:new int[]{9002,9003}) { Path p=storage(port); Files.move(p,p.resolveSibling(p.getFileName()+"_backup")); Files.writeString(p,"not a directory"); }
        Set<Path> before=chunkFiles(9001); upload("diskfailure.bin",bytes("failed"),503); check(file("diskfailure.bin")==null,"Failed file visible"); check(before.equals(chunkFiles(9001)),"Rollback leaked chunks"); pass("real DataNode disk errors and rollback");
        JsonObject original=requiredFile("three.bin"); upload("three.bin",bytes("replacement"),503); check(original.equals(requiredFile("three.bin")),"Old metadata changed"); download("three.bin",bytes("three")); check(before.equals(chunkFiles(9001)),"Replacement leaked chunks"); pass("failed same-name upload preserves previous metadata and data");
        fake(9004,null,null); waitFor(()->active().size()==4,"Fourth node not registered"); upload("retry.bin",bytes("retry"),200); check(locations(firstChunk("retry.bin")).equals(Set.of("localhost:9001","localhost:9004")),"Wrong retry replicas"); pass("retry alternative nodes and accept two confirmed writes");
        check(request("/kill?port=9001",null).code==200,"KILL failed"); waitFor(()->!processes.get(1).isAlive(),"KILL did not stop node"); download("retry.bin",bytes("retry")); pass("existing KILL endpoint and surviving-replica download");
        stopCluster(); launch("com.dfs.master.MasterNode"); waitFor(()->request("/status",null).code==200,"Master did not restart");
        FakeNode a=fake(9011,null,null), b=fake(9012,1,null), d=fake(9013,null,1); waitFor(()->active().size()==3,"Fake nodes failed to register");
        d.loseAckAfter=0; upload("lostack.bin",bytes("confirmed"),200); check(locations(firstChunk("lostack.bin")).equals(Set.of("localhost:9011","localhost:9012")),"Unconfirmed replica committed"); check(d.chunks.isEmpty(),"Lost ACK copy not cleaned"); download("lostack.bin",bytes("confirmed")); pass("lost ACK during successful upload excluded and cleaned up");
        for(FakeNode n:nodes) n.stores=0; d.loseAckAfter=1; List<Map<String,String>> prior=nodes.stream().map(Phase1Integration::snapshot).toList();
        upload("laterfailure.bin",payload((byte)'X',CHUNK,(byte)'Y',1),503); check(file("laterfailure.bin")==null,"Failed later-chunk file visible"); check(prior.equals(nodes.stream().map(Phase1Integration::snapshot).toList()),"Later-chunk rollback mismatch"); pass("later-chunk failure rolls back earlier chunks and lost-ACK copy");
    }
    public static void main(String[] args) throws Exception {
        probePorts(); root=Files.createTempDirectory("dfs-phase1-"); log=root.resolve("server.log");
        try { run(); System.out.println("ALL PHASE 1 TESTS PASSED"); }
        catch(Exception|AssertionError e) { System.err.println("Phase 1 failed: "+e); if(Files.exists(log)) System.err.println(Files.readString(log)); throw e; }
        finally { stopCluster(); try(var paths=Files.walk(root)) { for(Path p:paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(p); } }
    }
}
