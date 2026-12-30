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

        out.writeByte(OP_CODES.OP_REGISTER);
        out.writeUTF(username);
        out.writeUTF(password);
        out.writeUTF(institution);

        out.flush();
        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != OP_CODES.STATUS_SUCCESS){
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public boolean login(String username, String password, String institution) throws IOException, InterruptedException{
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_CODES.OP_LOGIN);
        out.writeUTF(username);
        out.writeUTF(password);
        out.writeUTF(institution);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != OP_CODES.STATUS_SUCCESS){
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public List<String> submitTask(TaskGraph graph, List<String> input) throws IOException, InterruptedException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_CODES.OP_SUBMIT_TASK);
        graph.serialize(out);
        out.writeInt(input.size());
        for (String s : input) {
            out.writeUTF(s);
        }
        out.flush();

        int tag = allocateTag();
        dem.send(tag, baos.toByteArray());

        while (true) {
            byte[] reply = dem.receive(tag);
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
            byte status = in.readByte();

            if (status == OP_CODES.STATUS_BLOCKED || status == OP_CODES.STATUS_RESUMED) {
                String msg = in.readUTF();
                System.out.println("[NOTIFICACAO] " + msg);
                continue;
            }
            if (status != OP_CODES.STATUS_SUCCESS) {
                String msg = in.readUTF();
                throw new IOException(msg);
            }

            int outputSize = in.readInt();
            List<String> output = new ArrayList<>();
            for (int i = 0; i < outputSize; i++) {
                output.add(in.readUTF());
            }
            return output;
        }
    }

    public String getStatus() throws IOException, InterruptedException{
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_CODES.OP_GET_STATUS);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != OP_CODES.STATUS_SUCCESS) {
            String msg = in.readUTF();
            throw new IOException(msg);
        }

        int tokensPerStep = in.readInt();
        int clientLimit = in.readInt();
        int instLimit = in.readInt();
        User user = User.deserialize(in);
        Institution inst = Institution.deserialize(in);

        return "Tokens por etapa: " + tokensPerStep
            + "\nTokens cliente: " + user.getConsumedTokens() + "/" + clientLimit
            + "\nTokens instituicao (" + inst.getName() + "): " + inst.getConsumedTokens() + "/" + instLimit
            + "\nTarefas ativas: " + user.getActiveTasks();
    }

    public boolean addAgent(String type, String host, int port, int maxConcurrency) throws IOException, InterruptedException{
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_CODES.OP_ADD_AGENT);
        out.writeUTF(type);
        out.writeUTF(host);
        out.writeInt(port);
        out.writeInt(maxConcurrency);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != OP_CODES.STATUS_SUCCESS) {
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public boolean removeAgent(int agentId) throws IOException, InterruptedException{
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_CODES.OP_REMOVE_AGENT);
        out.writeInt(agentId);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != OP_CODES.STATUS_SUCCESS) {
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public boolean resetWindow(boolean isInstitution, String targetName) throws IOException, InterruptedException{
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_CODES.OP_RESET_WINDOW);
        out.writeBoolean(isInstitution);
        out.writeUTF(targetName);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != OP_CODES.STATUS_SUCCESS) {
            String msg = in.readUTF();
            System.err.println(msg);
            return false;
        }
        return true;
    }

    public String getAdminStatus() throws IOException, InterruptedException{
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_CODES.OP_ADMIN_STATUS);
        out.flush();

        byte[] reply = request(baos.toByteArray());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(reply));
        byte status = in.readByte();
        if (status != OP_CODES.STATUS_SUCCESS){
            String msg = in.readUTF();
            throw new IOException(msg);
        }

        UserManager um = UserManager.deserialize(in);
        AgentManager am = AgentManager.deserialize(in);

        StringBuilder sb = new StringBuilder();
        sb.append("Tokens por etapa: ").append(um.get_tokens_per_step()).append("\n");
        sb.append("Limite por cliente: ").append(um.get_l_client()).append("\n");
        sb.append("Limite por instituicao: ").append(um.get_l_institution()).append("\n");
        
        sb.append("\nUtilizadores:\n");
        for (User u : um.getUsers().values()) {
            sb.append(u.toString()).append("\n");
        }

        sb.append("\nInstituicoes:\n");
        for (Institution inst : um.getInstitutions().values()) {
            sb.append(inst.toString()).append("\n");
        }

        sb.append("\nAgentes:\n").append(am.toString());

        return sb.toString();
    }
}