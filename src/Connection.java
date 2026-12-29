import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

public class Connection {
    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private boolean isAvailable;

    public Connection(String host, int port) throws IOException {
        this.socket = new Socket(host,port);
        this.in = new DataInputStream(this.socket.getInputStream());
        this.out = new DataOutputStream(this.socket.getOutputStream());
        this.isAvailable = true;
    }

    public void send(List<String> input) throws IOException {
        out.writeInt(input.size());
        for(String s : input)
            out.writeUTF(s);
        out.flush();
    }

    public List<String> receive() throws IOException {
        int output_size = in.readInt();
        List<String> output = new ArrayList<>();
        for(int i = 0;i < output_size;i++)
            output.add(in.readUTF());
        return output;

    }

    public boolean isAvailable() {
        return this.isAvailable;
    }

    public void setNotAvailable() {
        this.isAvailable = false;
    }

    public void setAvailable() {
        this.isAvailable = true;
    }

    public void close() throws IOException {
        socket.close();
    }

    public void serialize(DataOutputStream out) throws IOException {
        
    }

    public static Connection deserialize(DataInputStream in) throws IOException {
        
    }

}
