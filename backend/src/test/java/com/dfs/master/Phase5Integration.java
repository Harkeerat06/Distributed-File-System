package com.dfs.master;

import com.dfs.datanode.ChunkStorage;
import com.google.gson.JsonParser;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Standalone Java concurrency tests. Stop the regular cluster before running. */
public final class Phase5Integration {
    private static final int HTTP_PORT = 8080;
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private static final List<Process> processes = new ArrayList<>();
    private static Path root;
    private static int passed;

    public static void main(String[] args) throws Exception {
        for (int port : new int[]{HTTP_PORT, 9000, 9001, 9002}) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.setReuseAddress(true); socket.bind(new InetSocketAddress(port));
            }
        }
        root = Files.createTempDirectory("dfs-phase5-");
        try {
            storageTests(); heartbeatTest();
            launch("com.dfs.master.MasterNode");
            launch("com.dfs.datanode.DataNode", "9001");
            launch("com.dfs.datanode.DataNode", "9002");
            awaitNodes(); networkTests(); httpTests();
            System.out.println("Passed " + passed + " Phase 5 test groups.");
        } catch (Throwable failure) {
            Path log = root.resolve("cluster.log");
            if (Files.exists(log)) System.err.println(Files.readString(log));
            throw failure;
        } finally {
            for (Process p : processes) {
                p.destroy();
                if (!p.waitFor(5, TimeUnit.SECONDS)) { p.destroyForcibly(); p.waitFor(); }
            }
            try (var paths = Files.walk(root)) {
                for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(p);
            }
        }
    }

    private static void storageTests() throws Exception {
        String previous = System.getProperty("user.dir");
        System.setProperty("user.dir", root.toString());
        ChunkStorage storage;
        try { storage = new ChunkStorage("test"); }
        finally { System.setProperty("user.dir", previous); }
        // Inspect private locks only in tests; production callers cannot access them.
        var field = ChunkStorage.class.getDeclaredField("chunkLocks"); field.setAccessible(true);
        var stripes = (ReentrantReadWriteLock[]) field.get(storage);
        check(stripes.length == 64 && new HashSet<>(Arrays.asList(stripes)).size() == 64, "Expected 64 distinct locks");
        String id = UUID.randomUUID().toString();
        int stripe = Math.floorMod(id.hashCode(), 64);
        String other = UUID.randomUUID().toString();
        while (Math.floorMod(other.hashCode(), 64) == stripe) other = UUID.randomUUID().toString();
        String collision = UUID.randomUUID().toString();
        while (Math.floorMod(collision.hashCode(), 64) != stripe || collision.equals(id)) collision = UUID.randomUUID().toString();
        final String different = other, sameStripe = collision;
        var lock = stripes[stripe];
        byte[] a = new byte[1048576], b = new byte[a.length]; Arrays.fill(a, (byte)7); Arrays.fill(b, (byte)31);
        check(storage.saveChunk(id, a), "Initial STORE failed");
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            Future<Boolean> writer;
            lock.readLock().lock();
            try {
                check(Arrays.equals(pool.submit(() -> storage.readChunk(id)).get(3, TimeUnit.SECONDS), a), "Shared READ failed");
                writer = pool.submit(() -> storage.saveChunk(id, b)); awaitQueued(lock, 1);
                check(!writer.isDone(), "STORE overlapped READ");
                check(pool.submit(() -> storage.saveChunk(different, a)).get(3, TimeUnit.SECONDS), "Different stripe blocked");
            } finally { lock.readLock().unlock(); }
            check(writer.get(3, TimeUnit.SECONDS) && Arrays.equals(storage.readChunk(id), b), "Replacement failed");
            pass("64 stripes, shared READ, exclusive STORE, independent stripes");

            Future<Boolean> deletion;
            lock.readLock().lock();
            try { deletion = pool.submit(() -> storage.deleteChunk(id)); awaitQueued(lock, 1); check(!deletion.isDone(), "DELETE overlapped READ"); }
            finally { lock.readLock().unlock(); }
            check(deletion.get(3, TimeUnit.SECONDS) && storage.readChunk(id) == null && storage.deleteChunk(id), "DELETE failed");
            pass("READ/DELETE exclusion and idempotent DELETE");

            Future<Boolean> queuedStore, queuedDelete, colliding; Future<byte[]> queuedRead;
            lock.writeLock().lock();
            try {
                queuedStore = pool.submit(() -> storage.saveChunk(id, a));
                queuedDelete = pool.submit(() -> storage.deleteChunk(id));
                queuedRead = pool.submit(() -> storage.readChunk(id));
                colliding = pool.submit(() -> storage.saveChunk(sameStripe, b));
                awaitQueued(lock, 4);
                check(!queuedStore.isDone() && !queuedDelete.isDone() && !queuedRead.isDone() && !colliding.isDone(), "Exclusive stripe failed");
            } finally { lock.writeLock().unlock(); }
            check(queuedStore.get(3, TimeUnit.SECONDS) && queuedDelete.get(3, TimeUnit.SECONDS) && colliding.get(3, TimeUnit.SECONDS), "Queued mutations failed");
            byte[] result = queuedRead.get(3, TimeUnit.SECONDS);
            check(result == null || Arrays.equals(result, a), "Mixed bytes");
            check(Arrays.equals(storage.readChunk(sameStripe), b), "Colliding chunk failed");
            pass("Exclusive STORE/DELETE and READ/STORE; documented stripe collision");

            check(storage.saveChunk(id, a), "STORE failed");
            Future<?> w1 = pool.submit(() -> { for (int i=0;i<8;i++) check(storage.saveChunk(id,a), "STORE A failed"); });
            Future<?> w2 = pool.submit(() -> { for (int i=0;i<8;i++) check(storage.saveChunk(id,b), "STORE B failed"); });
            Future<?> reader = pool.submit(() -> { for (int i=0;i<16;i++) { byte[] data=storage.readChunk(id); check(Arrays.equals(data,a)||Arrays.equals(data,b), "Mixed version"); } });
            for (Future<?> future : List.of(w1,w2,reader)) future.get(10,TimeUnit.SECONDS);
            Path bad = root.resolve("storage_sim/test/" + id + ".chunk");
            check(storage.deleteChunk(id), "Cleanup failed"); Files.createDirectory(bad);
            check(!storage.saveChunk(id,a) && !storage.deleteChunk(id), "Directory incorrectly replaced or deleted"); Files.delete(bad);
            check(pool.submit(() -> storage.saveChunk(id,b)).get(3,TimeUnit.SECONDS), "Lock leaked after failure");
            pass("Concurrent STOREs and READs never return mixed bytes; locks released on failure");
        } finally { pool.shutdownNow(); pool.awaitTermination(5,TimeUnit.SECONDS); }
    }

    private static void awaitQueued(ReentrantReadWriteLock lock,int count) throws Exception {
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(3);
        while(lock.getQueueLength()<count && System.nanoTime()<deadline) Thread.sleep(5);
        check(lock.getQueueLength()>=count,"Conflicting operation did not wait for stripe");
    }
    @SuppressWarnings("unchecked")
    private static void heartbeatTest() throws Exception {
        HealthMonitor monitor=new HealthMonitor();
        var field=HealthMonitor.class.getDeclaredField("activeNodes"); field.setAccessible(true);
        var nodes=(ConcurrentHashMap<String,Long>)field.get(monitor);
        long now=System.currentTimeMillis(), stale=now-20000;
        nodes.put("node",stale); monitor.updateHeartbeat("node");
        check(!monitor.removeIfExpired("node",stale,now)&&nodes.containsKey("node"),"Fresh heartbeat removed");
        check(!monitor.removeIfExpired("node",nodes.get("node"),now),"Fresh node expired");
        nodes.put("node",stale); check(monitor.removeIfExpired("node",stale,now)&&!nodes.containsKey("node"),"Expired node retained");
        pass("Conditional heartbeat expiry preserves fresh timestamps");
    }
    private static Socket connect() throws IOException {
        Socket s=new Socket(); s.connect(new InetSocketAddress("127.0.0.1",9001),1000); s.setSoTimeout(2000); return s;
    }
    private static DataOutputStream command(Socket s,String cmd,String id) throws IOException {
        DataOutputStream out=new DataOutputStream(s.getOutputStream()); out.writeUTF(cmd); out.writeUTF(id); return out;
    }
    private static boolean delete(String id) throws IOException {
        try(Socket s=connect()) { command(s,"DELETE",id).flush(); return new DataInputStream(s.getInputStream()).readBoolean(); }
    }
    private static byte[] read(String id) throws IOException {
        try(Socket s=connect()) { command(s,"READ",id).flush(); DataInputStream in=new DataInputStream(s.getInputStream()); int n=in.readInt(); if(n==-1)return null; byte[] b=new byte[n]; in.readFully(b); return b; }
    }
    private static void networkTests() throws Exception {
        String id=UUID.randomUUID().toString();
        try(Socket delayed=connect()) {
            DataOutputStream out=command(delayed,"STORE",id); out.writeInt(4); out.writeByte(1); out.flush();
            check(delete(id),"DELETE blocked behind incomplete STORE"); check(read(id)==null,"Incomplete STORE published");
            out.write(new byte[]{2,3,4}); out.flush(); check(new DataInputStream(delayed.getInputStream()).readBoolean(),"Delayed STORE failed");
            check(Arrays.equals(read(id),new byte[]{1,2,3,4}),"Expected late STORE to recreate chunk"); check(delete(id),"Cleanup failed");
        }
        pass("Concurrent network requests; delayed STORE after DELETE remains an ordering limitation");
        List<Socket> held=new ArrayList<>();
        try {
            for(int i=0;i<20;i++) held.add(connect());
            try(Socket overflow=connect()) {
                boolean rejected; try { rejected=overflow.getInputStream().read()==-1; } catch(SocketException expected) { rejected=true; }
                check(rejected,"Overflow socket not closed");
            }
        } finally { for(Socket s:held)s.close(); }
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(5); boolean recovered=false;
        while(System.nanoTime()<deadline&&!recovered) { try { recovered=delete(id); } catch(IOException ignored) { Thread.sleep(50); } }
        check(recovered,"Worker pool did not recover"); pass("Four-worker pool, bounded queue and rejection cleanup");
        try(Socket idle=connect()) { idle.setSoTimeout(8000); check(idle.getInputStream().read()==-1,"Idle socket did not time out"); }
        check(delete(id),"Worker did not recover after timeout"); pass("Idle network request times out and releases worker");
    }
    private static void httpTests() throws Exception {
        byte[] a=new byte[1048583],b=new byte[a.length]; new Random(1).nextBytes(a); new Random(2).nextBytes(b); upload("existing",a);
        ExecutorService pool=Executors.newFixedThreadPool(6);
        try {
            CountDownLatch start=new CountDownLatch(1);
            List<Callable<Void>> tasks=List.of(
                ()->{start.await();upload("one",a);return null;}, ()->{start.await();upload("two",b);return null;},
                ()->{start.await();upload("same",a);return null;}, ()->{start.await();upload("same",b);return null;},
                ()->{start.await();check(Arrays.equals(download("existing"),a),"Concurrent download mismatch");return null;},
                ()->{start.await();check(Arrays.equals(download("existing"),a),"Concurrent download mismatch");return null;});
            List<Future<Void>> futures=new ArrayList<>(); for(var task:tasks)futures.add(pool.submit(task)); start.countDown();
            for(var future:futures)future.get(45,TimeUnit.SECONDS);
            check(Arrays.equals(download("one"),a)&&Arrays.equals(download("two"),b),"Concurrent upload lost data");
            byte[] same=download("same"); check(Arrays.equals(same,a)||Arrays.equals(same,b),"Mixed same-name upload");
            var snapshot=JsonParser.parseString(Files.readString(root.resolve("metadata.json"))).getAsJsonArray();
            Set<String> names=new HashSet<>(); for(var element:snapshot)names.add(element.getAsJsonObject().get("filename").getAsString());
            check(snapshot.size()==4&&names.equals(Set.of("existing","one","two","same")),"Concurrent commit lost records");
            pass("Concurrent HTTP uploads/downloads, same-name commits and persisted namespace");
        } finally { pool.shutdownNow(); pool.awaitTermination(5,TimeUnit.SECONDS); }
    }
    private static HttpRequest.Builder request(String path) { return HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+HTTP_PORT+path)).timeout(Duration.ofSeconds(40)); }
    private static void upload(String name,byte[] bytes) throws Exception { var r=HTTP.send(request("/upload?filename="+name).POST(HttpRequest.BodyPublishers.ofByteArray(bytes)).build(),HttpResponse.BodyHandlers.ofString()); check(r.statusCode()==200,"Upload failed: "+name+" "+r.statusCode()); }
    private static byte[] download(String name) throws Exception { var r=HTTP.send(request("/download?filename="+name).GET().build(),HttpResponse.BodyHandlers.ofByteArray()); check(r.statusCode()==200,"Download failed: "+name); return r.body(); }
    private static void awaitNodes() throws Exception {
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);
        while(System.nanoTime()<deadline) {
            try { var r=HTTP.send(request("/status").GET().build(),HttpResponse.BodyHandlers.ofString()); if(r.statusCode()==200&&JsonParser.parseString(r.body()).getAsJsonObject().getAsJsonArray("activeNodes").size()==2)return; } catch(IOException|RuntimeException ignored){} Thread.sleep(100);
        }
        throw new AssertionError("Nodes did not register");
    }
    private static void launch(String main,String...args) throws IOException {
        String cp=Arrays.stream(System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))).map(p->Path.of(p).toAbsolutePath().toString()).collect(Collectors.joining(File.pathSeparator));
        String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        List<String> cmd=new ArrayList<>(List.of(java,"-Xmx64m","-cp",cp,main)); cmd.addAll(Arrays.asList(args));
        processes.add(new ProcessBuilder(cmd).directory(root.toFile()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(root.resolve("cluster.log").toFile())).start());
    }
    private static void check(boolean condition,String message) { if(!condition)throw new AssertionError(message); }
    private static void pass(String message) { passed++;System.out.println("PASS: "+message); }
}
