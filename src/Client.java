import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import java.net.Socket;

public class Client implements AutoCloseable{
    private static final byte OP_REGISTER = 1;
    private static final byte OP_LOGIN = 2;
    private static final byte OP_SUBMIT_TASK = 3;
    private static final byte OP_GET_STATUS = 4;
    private static final byte OP_ADD_AGENT = 5;
    private static final byte OP_REMOVE_AGENT = 6;
    private static final byte OP_RESET_WINDOW = 7;
    private static final byte OP_ADMIN_STATUS = 8;
    private static final byte STATUS_SUCCESS = 0;
    private static final byte STATUS_ERROR = 1;

    private final Demultiplexer dem;

    private int nextTag = 1;
    private final ReentrantLock tagLock = new ReentrantLock();

    public Client(String host, int port) throws IOException{
        Socket s = new Socket(host, port);
        TaggedConnection c =  new TaggedConnection(s);
        this.dem = new Demultiplexer(c);
        this.dem.start();
    }

    public void close() throws IOException{
        this.dem.close();
    }

    private int allocateTag(){
        tagLock.lock();
        try{
            return nextTag++;
        }finally{
            tagLock.unlock();
        }
    }

    private byte[] request(byte[] payload) throws IOException, InterruptedException{
        int tag = allocateTag();
        dem.send(tag,payload);
        return dem.receive(tag);
    }

    public boolean register(String username, String password, String institution) throws IOException, InterruptedException{
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);

        out.writeByte(OP_REGISTER);
        out.writeUTF(username);
        out.writeUTF(password);
        out.writeUTF(institution);

        out.flush();
        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != STATUS_SUCCESS){
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public boolean login(String username, String password, String institution) throws IOException, InterruptedException{
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_LOGIN);
        out.writeUTF(username);
        out.writeUTF(password);
        out.writeUTF(institution);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != STATUS_SUCCESS){
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public List<String> submitTask(TaskGraph graph, List<String> input) throws IOException, InterruptedException{
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_SUBMIT_TASK);
        graph.serialize(out);
        out.writeInt(input.size());
        for (String s : input){
            out.writeUTF(s);
        }
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != STATUS_SUCCESS){
            String msg = in.readUTF();
            throw new IOException(msg);
        }
        else{
            int outputSize = in.readInt();
            List<String> output = new ArrayList<>();
            for (int i = 0; i < outputSize; i++){
                output.add(in.readUTF());
            }
            return output;
        }
    }

    public String getStatus() throws IOException, InterruptedException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_GET_STATUS);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != STATUS_SUCCESS) {
            String msg = in.readUTF();
            throw new IOException(msg);
        }

        int clientTokens = in.readInt();
        int clientLimit = in.readInt();
        int instTokens = in.readInt();
        int instLimit = in.readInt();

        int numActiveTasks = in.readInt();
        List<Integer> activeTasks = new ArrayList<>();
        for (int i = 0; i < numActiveTasks; i++) {
            activeTasks.add(in.readInt());
        }

        return "Tokens cliente: " + clientTokens + "/" + clientLimit + "\nTokens instituicao: " + instTokens + "/" + instLimit + "\nTarefas ativas: " + activeTasks;
    }

    public boolean addAgent(String type, String host, int port, int maxConcurrency) throws IOException, InterruptedException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_ADD_AGENT);
        out.writeUTF(type);
        out.writeUTF(host);
        out.writeInt(port);
        out.writeInt(maxConcurrency);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != STATUS_SUCCESS) {
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public boolean removeAgent(int agentId) throws IOException, InterruptedException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_REMOVE_AGENT);
        out.writeInt(agentId);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != STATUS_SUCCESS) {
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public boolean resetWindow(boolean isInstitution, String targetName) throws IOException, InterruptedException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_RESET_WINDOW);
        out.writeBoolean(isInstitution);
        out.writeUTF(targetName);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != STATUS_SUCCESS) {
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public String getAdminStatus() throws IOException, InterruptedException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_ADMIN_STATUS);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != STATUS_SUCCESS) {
            String msg = in.readUTF();
            throw new IOException(msg);
        }

        int numAgents = in.readInt();
        StringBuilder sb = new StringBuilder();
        sb.append("Agentes registados (").append(numAgents).append("):\n");
        for (int i = 0; i < numAgents; i++) {
            int id = in.readInt();
            String type = in.readUTF();
            String host = in.readUTF();
            int port = in.readInt();
            int active = in.readInt();
            int max = in.readInt();
            boolean removing = in.readBoolean();
            
            sb.append("ID ").append(id)
              .append(" - ").append(type)
              .append(" (").append(host).append(":").append(port).append(")")
              .append(" execucao: ").append(active).append("/").append(max);
            if (removing) {
                sb.append(" [a remover]");
            }
            sb.append("\n");
        }
        return sb.toString();
    }
}