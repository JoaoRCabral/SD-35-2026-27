import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class TestesDesempenho {
    private static final String HOST = "localhost";
    private static final int PORT = 12345;

    public static void main(String[] args) throws Exception {
        System.out.println("=== A preparar ambiente (Admin + Agentes A, B e C) ===");
        try (Client admin = new Client(HOST, PORT)) {
            admin.login("admin", "admin", "admins");
            // Adiciona agentes caso ainda nao estejam registados
            admin.addAgent("A", HOST, 9001, 4);
            admin.addAgent("B", HOST, 9002, 4);
            admin.addAgent("C", HOST, 9003, 4);
        }

        // 1. Diferentes tipos de operacoes (ex.: 10 clientes durante 5 segundos)
        System.out.println("\n=== 1. CARGAS DE TRABALHO (10 clientes, 5s cada) ===");
        runWorkload("SO_LEITURA (getStatus)", 10, 5000, "READ");
        runWorkload("MISTO (70% getStatus / 30% submitTask)", 10, 5000, "MIXED");
        runWorkload("DAG (A -> {B,C} -> A)", 10, 5000, "DAG");

        // 2. Escalabilidade (aumento do numero de clientes)
        System.out.println("\n=== 2. ESCALABILIDADE (MISTO, 5s por patamar) ===");
        int[] clientCounts = {1, 2, 5, 10, 20};
        for (int n : clientCounts) {
            runWorkload("Escalabilidade N=" + n, n, 5000, "MIXED");
        }

        System.out.println("\n=== 3. ROBUSTEZ (Cliente lento vs Cliente normal) ===");
        testSlowClientRobustness();

        System.out.println("\n=== TESTES CONCLUIDOS ===");
    }

    private static void runWorkload(String name, int numClients, long durationMs, String mode) throws Exception {
        long endTime = System.currentTimeMillis() + durationMs;
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numClients);

        AtomicInteger totalOps = new AtomicInteger(0);
        AtomicInteger totalErrors = new AtomicInteger(0);
        AtomicLong totalLatencyNs = new AtomicLong(0);

        String[] users = new String[numClients];
        for (int i = 0; i < numClients; i++) {
            users[i] = "bench_" + mode + "_" + numClients + "_" + i + "_" + System.nanoTime();
        }

        for (int i = 0; i < numClients; i++) {
            final String user = users[i];
            new Thread(() -> {
                try (Client c = new Client(HOST, PORT)) {
                    c.register(user, "123", "inst_" + user);
                    c.login(user, "123", "inst_" + user);

                    TaskGraph singleA = new TaskGraph(1, 1);
                    singleA.addNode(1, "A");

                    TaskGraph dagDiamond = new TaskGraph(1, 4);
                    dagDiamond.addNode(1, "A");
                    dagDiamond.addNode(2, "B");
                    dagDiamond.addNode(3, "C"); 
                    dagDiamond.addNode(4, "A");
                    
                    dagDiamond.addEdge(1, 2);
                    dagDiamond.addEdge(1, 3);
                    dagDiamond.addEdge(2, 4);
                    dagDiamond.addEdge(3, 4);

                    startLatch.await();

                    int iter = 0;
                    while (System.currentTimeMillis() < endTime) {
                        long t0 = System.nanoTime();
                        try {
                            if (mode.equals("READ")) {
                                c.getStatus();
                            } else if (mode.equals("DAG")) {
                                c.submitTask(dagDiamond, List.of("payload-" + iter));
                            } else {
                                // MIXED: 70% getStatus, 30% submitTask
                                if (iter % 10 < 7) {
                                    c.getStatus();
                                } else {
                                    c.submitTask(singleA, List.of("payload-" + iter));
                                }
                            }
                            long t1 = System.nanoTime();
                            totalLatencyNs.addAndGet(t1 - t0);
                            totalOps.incrementAndGet();
                        } catch (Exception e) {
                            totalErrors.incrementAndGet();
                        }
                        iter++;
                    }
                } catch (Exception e) {
                    totalErrors.incrementAndGet();
                } finally {
                    doneLatch.countDown();
                }
            }).start();
        }

        long realStart = System.currentTimeMillis();
        startLatch.countDown();
        doneLatch.await();
        double elapsedSec = (System.currentTimeMillis() - realStart) / 1000.0;

        int ops = totalOps.get();
        double throughput = ops / elapsedSec;
        double avgLatencyMs = ops > 0 ? (totalLatencyNs.get() / 1_000_000.0) / ops : 0.0;

        System.out.printf("  %-40s | ops: %5d | erros: %3d | throughput: %8.2f ops/s | latencia media: %7.2f ms%n",
                name, ops, totalErrors.get(), throughput, avgLatencyMs);
    }


    private static void testSlowClientRobustness() throws Exception {
        String slowUser = "slow_user_" + System.nanoTime();
        String goodUser = "good_user_" + System.nanoTime();

        Socket slowSocket = new Socket(HOST, PORT);
        TaggedConnection slowConn = new TaggedConnection(slowSocket);

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_CODES.OP_REGISTER);
        out.writeUTF(slowUser);
        out.writeUTF("123");
        out.writeUTF("inst_slow");
        out.flush();
        slowConn.send(1, baos.toByteArray());
        slowConn.receive();

        baos.reset();
        out = new DataOutputStream(baos);
        out.writeByte(OP_CODES.OP_LOGIN);
        out.writeUTF(slowUser);
        out.writeUTF("123");
        out.writeUTF("inst_slow");
        out.flush();
        slowConn.send(2, baos.toByteArray());
        slowConn.receive();

        AtomicInteger sentBySlow = new AtomicInteger(0);
        Thread slowSender = new Thread(() -> {
            try {
                ByteArrayOutputStream req = new ByteArrayOutputStream();
                DataOutputStream dout = new DataOutputStream(req);
                dout.writeByte(OP_CODES.OP_GET_STATUS);
                dout.flush();
                byte[] payload = req.toByteArray();

                for (int i = 3; i < 5003; i++) {
                    slowConn.send(i, payload);
                    sentBySlow.incrementAndGet();
                }
            } catch (IOException ignored) {
            }
        });
        slowSender.setDaemon(true);
        slowSender.start();

        Thread.sleep(500);

        try (Client good = new Client(HOST, PORT)) {
            good.register(goodUser, "123", "inst_good");
            good.login(goodUser, "123", "inst_good");

            int okOps = 0;
            long sumLatNs = 0;
            for (int i = 0; i < 50; i++) {
                long t0 = System.nanoTime();
                good.getStatus();
                sumLatNs += (System.nanoTime() - t0);
                okOps++;
            }
            double avgMs = (sumLatNs / 1_000_000.0) / okOps;
            System.out.printf("  Cliente normal durante flood do lento: %d/50 ops OK | latencia media: %.2f ms (lento enviou %d pedidos sem ler)%n",
                    okOps, avgMs, sentBySlow.get());
        } finally {
            slowConn.close();
        }
    }
}