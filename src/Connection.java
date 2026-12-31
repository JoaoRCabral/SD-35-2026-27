import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

public class Connection {
    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private boolean isAvailable;
    private final ReentrantLock lock = new ReentrantLock();

    public Connection(String host, int port) throws IOException {
        this.socket = new Socket(host, port);
        this.in = new DataInputStream(new BufferedInputStream(this.socket.getInputStream()));
        this.out = new DataOutputStream(new BufferedOutputStream(this.socket.getOutputStream()));
        this.isAvailable = true;
    }

    public void send(List<String> input) throws IOException {
        out.writeInt(input.size());
        for (String s : input)
            out.writeUTF(s);
        out.flush();
    }

    public List<String> receive() throws IOException {
        int output_size = in.readInt();
        List<String> output = new ArrayList<>();
        for (int i = 0; i < output_size; i++)
            output.add(in.readUTF());
        return output;
    }

    public boolean isAvailable() {
        lock.lock();
        try {
            return this.isAvailable;
        } finally {
            lock.unlock();
        }
    }

    public void setNotAvailable() {
        lock.lock();
        try {
            this.isAvailable = false;
        } finally {
            lock.unlock();
        }
    }

    public void setAvailable() {
        lock.lock();
        try {
            this.isAvailable = true;
        } finally {
            lock.unlock();
        }
    }

    public void close() throws IOException {
        socket.close();
    }
}