import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class Demultiplexer implements AutoCloseable {
    private final TaggedConnection connection;
    private final Lock lock = new ReentrantLock();
    private final Map<Integer, Entry> map = new HashMap<>();
    private IOException exception = null;

    private class Entry {
        final Condition condition = lock.newCondition();
        final Deque<byte[]> queue = new ArrayDeque<>();
    }

    public Demultiplexer(TaggedConnection connection) {
        this.connection = connection;
    }

    private Entry get(int tag) {
        Entry e = map.get(tag);
        if (e == null) {
            e = new Entry();
            map.put(tag, e);
        }
        return e;
    }

    public void start() {
        new Thread(() -> {
            try {
                while (true) {
                    TaggedConnection.Frame frame = connection.receive();

                    if (frame.tag == 0) {
                        System.out.println("\n[AVISO DO SERVIDOR] " + new String(frame.data));
                        continue;
                    }

                    lock.lock();
                    try {
                        Entry e = get(frame.tag);
                        e.queue.add(frame.data);
                        e.condition.signal(); // Acorda uma thread que esteja à espera desta tag
                    } finally {
                        lock.unlock();
                    }
                }
            } catch (IOException e) {
                // Caso ocorra um erro de I/O (ex: socket fechado), guarda a exceção e acorda todas as threads
                lock.lock();
                try {
                    this.exception = e;
                    map.values().forEach(entry -> entry.condition.signalAll());
                } finally {
                    lock.unlock();
                }
            }
        }).start();
    }

    public void send(TaggedConnection.Frame frame) throws IOException {
        connection.send(frame);
    }

    public void send(int tag, byte[] data) throws IOException {
        connection.send(tag, data);
    }

    public byte[] receive(int tag) throws IOException, InterruptedException {
        lock.lock();
        try {
            Entry e = get(tag);
            // Enquanto não houver mensagens para esta tag e não tiver ocorrido erro na conexão
            while (e.queue.isEmpty() && exception == null) {
                e.condition.await();
            }
            if (!e.queue.isEmpty()) {
                return e.queue.poll();
            } else {
                throw exception;
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() throws IOException {
        connection.close();
    }
}