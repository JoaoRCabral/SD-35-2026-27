import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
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
            for(Connection c : this.connections) {
                if(c.isAvailable()) c.close();
            }
            this.hasAvailableConnections.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public List<String> doStep(List<String> input) throws InterruptedException, IOException {
        lock.lock();
        try {
            while (this.activeConns >= this.maxConcurrency && !this.closing) {
                this.hasAvailableConnections.await();
            }
            if(this.closing) return null;
            Connection c = this.getAvailableConn();
            this.activeConns++;
            c.send(input);
            // deve faltar aqui algures uma condicao para nao bloquear o lock enquanto se espera pelo output?
            List<String> output = c.receive();
            c.setAvailable();
            this.activeConns--;
            this.hasAvailableConnections.signalAll();
            if(this.closing) c.close();
            return output;
        } finally {
            lock.unlock();
        }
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
        
    }

    public static Agent deserialize(DataInputStream in) throws IOException {
        
    }

}
