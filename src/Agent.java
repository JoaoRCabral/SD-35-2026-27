import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class Agent {
    private final int id;
    private final String type;
    private final String host;
    private final int port;
    private int activeConns;
    private final int maxConcurrency;
    private final List<Connection> connections;
    private boolean closing;

    private ReentrantLock lock = new ReentrantLock();
    private Condition hasAvailableConnections = lock.newCondition();
    private Condition allConnsDone = lock.newCondition();

    public Agent(int id, String type, String host, int port, int maxConcurrency) throws IOException {
        this.id = id;
        this.type = type;
        this.host = host;
        this.port = port;
        this.activeConns = 0;
        this.maxConcurrency = maxConcurrency;
        this.closing = false;
        this.connections = new ArrayList<>();
        for(int i = 0;i < maxConcurrency;i++) {
            connections.add(new Connection(host,port));
        }
    }

    // Construtor para desserialização no lado do cliente (não abre sockets)
    public Agent(int id, String type, String host, int port, int activeConns, int maxConcurrency, boolean closing) {
        this.id = id;
        this.type = type;
        this.host = host;
        this.port = port;
        this.activeConns = activeConns;
        this.maxConcurrency = maxConcurrency;
        this.closing = closing;
        this.connections = new ArrayList<>();
    }

    public int getId() {
        lock.lock();
        try {
            return this.id;
        } finally {
            lock.unlock();
        }
    }

    public String getType() {
        lock.lock();
        try {
            return this.type;
        } finally {
            lock.unlock();
        }
    }

    public String getHost() {
        lock.lock();
        try {
            return this.host;
        } finally {
            lock.unlock();
        }
    }

    public int getPort() {
        lock.lock();
        try {
            return this.port;
        } finally {
            lock.unlock();
        }
    }

    public boolean isAvailable() {
        lock.lock();
        try {
            return this.activeConns < this.maxConcurrency;
        } finally {
            lock.unlock();
        }
    }

    public void close() throws IOException {
        lock.lock();
        try {
            this.closing = true;
            // Acorda todas as threads que estavam à espera de conexão livre neste agente
            this.hasAvailableConnections.signalAll();

            // Fecha as conexões que já estão livres
            for (Connection c : this.connections) {
                if (c.isAvailable()) c.close();
            }

            // Espera até que os RPCs em curso terminem todos
            while (this.activeConns > 0) {
                try {
                    this.allConnsDone.await();
                } catch (InterruptedException ignored) {}
            }
        } finally {
            lock.unlock();
        }
    }

    public List<String> doStep(List<String> input) throws InterruptedException, IOException {
        Connection c;
        lock.lock();
        try {
            while (this.activeConns >= this.maxConcurrency && !this.closing) {
                this.hasAvailableConnections.await();
            }
            if (this.closing) return null;
            c = this.getAvailableConn();
            this.activeConns++;
        } finally {
            lock.unlock();
        }
        List<String> output;
        try {
            c.send(input);
            output = c.receive();
        } finally {
            lock.lock();
            try {
                c.setAvailable();
                this.activeConns--;
                if (this.closing) {
                    c.close();
                    if (this.activeConns == 0) {
                        this.allConnsDone.signal();
                    }
                } else {
                    this.hasAvailableConnections.signal();
                }
            } finally {
                lock.unlock();
            }
        }
        return output;
    }

    private Connection getAvailableConn() {
        lock.lock();
        try {
            for(Connection c : this.connections) {
                if(c.isAvailable()) {
                    c.setNotAvailable();
                    return c;
                }
            }
            return null;
        } finally {
            lock.unlock();
        }
    }

    public void serialize(DataOutputStream out) throws IOException {
        lock.lock();
        try {
            out.writeInt(this.id);
            out.writeUTF(this.type);
            out.writeUTF(this.host);
            out.writeInt(this.port);
            out.writeInt(this.activeConns);
            out.writeInt(this.maxConcurrency);
            out.writeBoolean(this.closing);
        } finally {
            lock.unlock();
        }
    }

    public static Agent deserialize(DataInputStream in) throws IOException {
        int id = in.readInt();
        String type = in.readUTF();
        String host = in.readUTF();
        int port = in.readInt();
        int activeConns = in.readInt();
        int maxConcurrency = in.readInt();
        boolean closing = in.readBoolean();
        return new Agent(id, type, host, port, activeConns, maxConcurrency, closing);
    }

}
