package com.dfs.master;

import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import com.google.gson.*;

/** Standalone Java integration tests; no Python or additional dependencies. */
public final class Phase3Integration {
    private static final int HTTP_PORT = 8080;
    private static final int CHUNK = 1024 * 1024;
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private static final List<Process> processes = new ArrayList<>();
    private static Path root;
    public static void main(String[] args) throws Exception {
        for (int port : new int[]{HTTP_PORT, 9000, 9001, 9002}) {
            try (ServerSocket s = new ServerSocket()) { s.setReuseAddress(true); s.bind(new InetSocketAddress(port)); }
        }
        root = Files.createTempDirectory("dfs-phase3-");
        try {
            launch("com.dfs.master.MasterNode");
            launch("com.dfs.datanode.DataNode", "9001");
            launch("com.dfs.datanode.DataNode", "9002");
            await(() -> status().getAsJsonArray("activeNodes").size() == 2, "Nodes not registered");
            for (int size : new int[]{0, 1, CHUNK-1, CHUNK, CHUNK+1, 2*CHUNK}) {
                Path source = root.resolve("source.bin");
                writeFile(source, size);
                String name = "size-" + size;
                upload(name, HttpRequest.BodyPublishers.ofFile(source));
                compare(name, source);
                check(record(name).get("fileSize").getAsLong() == size, "Wrong size");
                check(record(name).getAsJsonArray("chunks").size() == (size+CHUNK-1)/CHUNK, "Wrong chunk count");
            }
            System.out.println("PASS: empty, partial, exact and multiple chunks");
            Path source = root.resolve("large.bin");
            writeFile(source, 48L*CHUNK+37);
            upload("large", HttpRequest.BodyPublishers.ofFile(source));
            compare("large", source);
            System.out.println("PASS: 48 MiB + 37 bytes through a Master with -Xmx32m");
            Path small = root.resolve("unknown.bin"); writeFile(small, CHUNK+17);
            upload("unknown", HttpRequest.BodyPublishers.ofInputStream(() -> {
                try { return Files.newInputStream(small); } catch (IOException e) { throw new UncheckedIOException(e); }
            }));
            compare("unknown", small);
            System.out.println("PASS: unknown-length chunked HTTP request");
            // Abort a large response, then check the cluster still serves healthy files.
            try (Socket socket = new Socket("127.0.0.1", HTTP_PORT)) {
                socket.setSoTimeout(5000);
                socket.getOutputStream().write(("GET /download?filename=large HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                        .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                check(socket.getInputStream().readNBytes(4096).length == 4096, "Download did not start");
                socket.setSoLinger(true, 0);
            }
            compare("unknown", small);
            System.out.println("PASS: client-aborted download does not prevent subsequent retrieval");
            Set<Path> before = chunksOnDisk();
            try (Socket s = new Socket("127.0.0.1", HTTP_PORT)) {
                OutputStream out = s.getOutputStream();
                out.write(("POST /upload?filename=interrupted HTTP/1.1\r\nHost: localhost\r\nContent-Length: " + (3*CHUNK) + "\r\nConnection: close\r\n\r\n").getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                out.write(new byte[CHUNK]); out.flush();
                await(() -> chunksOnDisk().size() >= before.size()+2, "First chunk not replicated before request ended");
                s.shutdownOutput();
            }
            await(() -> chunksOnDisk().equals(before), "Interrupted upload did not roll back");
            check(record("interrupted") == null, "Interrupted upload published metadata");
            System.out.println("PASS: incremental storage and rollback on interrupted upload");
            JsonArray parts = record("unknown").getAsJsonArray("chunks");
            JsonObject first = parts.get(0).getAsJsonObject();
            Path bad = replicaPath(first, 0);
            Files.write(bad, new byte[]{1});
            compare("unknown", small);
            System.out.println("PASS: wrong-length replica fallback");
            try (RandomAccessFile file = new RandomAccessFile(bad.toFile(), "rw")) {
                file.setLength(2L * CHUNK);
            }
            compare("unknown", small);
            System.out.println("PASS: oversized stored chunk rejected, healthy replica used");
            JsonObject last = parts.get(1).getAsJsonObject();
            for (int i=0;i<last.getAsJsonArray("nodeLocations").size();i++) Files.delete(replicaPath(last,i));
            var response = HTTP.send(request("/download?filename=unknown").GET().build(), HttpResponse.BodyHandlers.ofInputStream());
            check(response.statusCode()==200, "First chunk should have been available");
            boolean truncated=false;
            try (InputStream in=response.body()) { in.transferTo(OutputStream.nullOutputStream()); }
            catch(IOException expected) { truncated=true; }
            check(truncated, "Incomplete download reported as successful");
            System.out.println("PASS: later missing chunk produces truncated fixed-length response");
            for (int i=0;i<first.getAsJsonArray("nodeLocations").size();i++) Files.deleteIfExists(replicaPath(first,i));
            check(HTTP.send(request("/download?filename=unknown").GET().build(), HttpResponse.BodyHandlers.discarding()).statusCode()==500, "First chunk failure should be HTTP 500");
            System.out.println("PASS: first missing chunk returns HTTP 500");
        } finally {
            for (Process p : processes) { p.destroy(); if (!p.waitFor(5,TimeUnit.SECONDS)) {p.destroyForcibly();p.waitFor();} }
            try(var paths=Files.walk(root)) { for(Path p:paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(p); }
        }
    }
    private static void launch(String main, String... args) throws IOException {
        String cp=Arrays.stream(System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))).map(p->Path.of(p).toAbsolutePath().toString()).collect(Collectors.joining(File.pathSeparator));
        String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        List<String> cmd=new ArrayList<>(List.of(java,"-Xmx32m","-cp",cp,main));cmd.addAll(Arrays.asList(args));
        processes.add(new ProcessBuilder(cmd).directory(root.toFile()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(root.resolve("cluster.log").toFile())).start());
    }
    private static HttpRequest.Builder request(String path) { return HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+HTTP_PORT+path)).timeout(Duration.ofSeconds(90)); }
    private static JsonObject status() throws Exception { return JsonParser.parseString(HTTP.send(request("/status").GET().build(),HttpResponse.BodyHandlers.ofString()).body()).getAsJsonObject(); }
    private static JsonObject record(String name) throws Exception {
        for(JsonElement e:JsonParser.parseString(Files.readString(root.resolve("metadata.json"))).getAsJsonArray()) { JsonObject o=e.getAsJsonObject(); if(o.get("filename").getAsString().equals(name)) return o; } return null;
    }
    private static void upload(String name,HttpRequest.BodyPublisher body) throws Exception { check(HTTP.send(request("/upload?filename="+name).POST(body).build(),HttpResponse.BodyHandlers.ofString()).statusCode()==200,"Upload failed: "+name); }
    private static void compare(String name,Path source) throws Exception {
        Path target=root.resolve("download.bin"); Files.deleteIfExists(target);
        var r=HTTP.send(request("/download?filename="+name).GET().build(),HttpResponse.BodyHandlers.ofFile(target));
        check(r.statusCode()==200 && Files.mismatch(source,target)==-1,"Download mismatch: "+name);
    }
    private static void writeFile(Path path,long size) throws IOException {
        Random r=new Random(817);byte[] buf=new byte[8192];try(OutputStream out=Files.newOutputStream(path)){while(size>0){r.nextBytes(buf);int n=(int)Math.min(size,buf.length);out.write(buf,0,n);size-=n;}}
    }
    private static Path replicaPath(JsonObject chunk,int i) {
        String port=chunk.getAsJsonArray("nodeLocations").get(i).getAsString().split(":")[1];
        return root.resolve("storage_sim/node_"+port+"/"+chunk.get("chunkId").getAsString()+".chunk");
    }
    private static Set<Path> chunksOnDisk() throws IOException { try(var paths=Files.walk(root)){return paths.filter(p->p.toString().endsWith(".chunk")).collect(Collectors.toSet());} }
    private interface Condition { boolean test() throws Exception; }
    private static void await(Condition c,String message) throws Exception { long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);while(System.nanoTime()<end){try{if(c.test())return;}catch(Exception ignored){} Thread.sleep(100);}throw new AssertionError(message); }
    private static void check(boolean condition,String message){if(!condition)throw new AssertionError(message);}
}
