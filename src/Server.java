import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Gere a sessão de um cliente ligado ao servidor através de uma TaggedConnection.
 * 
 * Orquestra a comunicação de forma assíncrona usando duas threads dedicadas por cliente:
 * - readLoop: lê continuamente pedidos com tags únicas, despacha operações rápidas na hora
 *   e lança threads auxiliares para executar tarefas demoradas sem bloquear a leitura.
 * - writeLoop: retira respostas da fila de saída (outQueue) e envia-as pelo socket,
 *   garantindo que apenas esta thread escreve no socket e que clientes lentos não bloqueiam o servidor.
 */

class ServerWorker {
    private final TaggedConnection connection;
    private final UserManager userManager;
    private final AgentManager agentManager;

    private User authenticatedUser = null;

    private final LinkedList<TaggedConnection.Frame> outQueue = new LinkedList<>();
    private final ReentrantLock queueLock = new ReentrantLock();
    private final Condition hasFrames = queueLock.newCondition();

    private boolean closed = false;

    public ServerWorker(Socket socket, UserManager userManager, AgentManager agentManager) throws IOException {
        this.connection = new TaggedConnection(socket);
        this.userManager = userManager;
        this.agentManager = agentManager;
    }

    public void start() {
        new Thread(() -> this.writeLoop()).start();
        new Thread(() -> this.readLoop()).start();
    }

    private void sendReply(int tag, byte[] data) {
        queueLock.lock();
        try {
            if (!closed) {
                outQueue.add(new TaggedConnection.Frame(tag, data));
                hasFrames.signal();
            }
        } finally {
            queueLock.unlock();
        }
    }

    private void writeLoop() {
        try {
            while (true) {
                TaggedConnection.Frame frame;
                queueLock.lock();
                try {
                    while (outQueue.isEmpty() && !closed) {
                        hasFrames.await();
                    }
                    if (closed && outQueue.isEmpty()) break;
                    frame = outQueue.poll();
                } finally {
                    queueLock.unlock();
                }
                connection.send(frame); 
            }
        } catch (Exception e) {
            close();
        }
    }

    private void readLoop() {
        try {
            while (true) {
                TaggedConnection.Frame rcv_frame = connection.receive();

                new Thread(() -> this.process_frame(rcv_frame)).start();
            }
        } catch (EOFException e) {
            System.out.println("Cliente desligou-se.");
        } catch (Exception e) {
            System.out.println("Erro na ligação: " + e.getMessage());
        } finally {
            close();
        }
    }

    private void process_frame(TaggedConnection.Frame rcv_frame) {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(rcv_frame.data));
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);

        try {
            byte opcode = in.readByte();

            switch(opcode) {
                case OP_CODES.OP_REGISTER:
                    String username = in.readUTF();
                    String password = in.readUTF();
                    String institution = in.readUTF();

                    if(institution.equals("admins") && (authenticatedUser == null || !authenticatedUser.isAdmin())) {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Erro! Para efetuar esta ação deve estar autenticado em uma conta de administrador!");
                        break;
                    }

                    boolean success = this.userManager.registerUser(username,password,institution);

                    if(success)
                        out.writeByte(OP_CODES.STATUS_SUCCESS);
                    else {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Registo falhou! Cliente já existe!");
                    }
                    break;

                case OP_CODES.OP_LOGIN:
                    username = in.readUTF();
                    password = in.readUTF();
                    institution = in.readUTF();

                    this.authenticatedUser = this.userManager.login(username,password,institution);

                    if(this.authenticatedUser != null)
                        out.writeByte(OP_CODES.STATUS_SUCCESS);
                    else {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Autenticação falhou! Credenciais erradas!");
                    }
                    break;

                case OP_CODES.OP_SUBMIT_TASK:
                    if(authenticatedUser == null) {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Erro! Para efetuar esta ação deve estar autenticado!");
                        break;
                    }

                    TaskGraph task = TaskGraph.deserialize(in);
                    int input_size = in.readInt();
                    List<String> input = new ArrayList<String>();
                    for (int i = 0;i < input_size;i++){
                        input.add(in.readUTF());
                    }

                    List<String> output = this.do_task(task,input);

                    if(output != null) {
                        out.writeByte(OP_CODES.STATUS_SUCCESS);
                        out.writeInt(output.size());
                        for (String s : output) {
                            out.writeUTF(s);
                        }
                    } else {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Não foi possível realizar a tarefa!");
                    }
                    break;

                case OP_CODES.OP_GET_STATUS:
                    if(authenticatedUser == null) {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Erro! Para efetuar esta ação deve estar autenticado!");
                        break;
                    }

                    out.writeByte(OP_CODES.STATUS_SUCCESS);
                    out.writeInt(this.userManager.get_tokens_per_step());
                    out.writeInt(this.userManager.get_l_client());
                    out.writeInt(this.userManager.get_l_institution());
                    this.authenticatedUser.serialize(out);
                    this.userManager.getInstitution(this.authenticatedUser.getInstitution()).serialize(out);
                    break;

                case OP_CODES.OP_ADD_AGENT:
                    if(authenticatedUser == null || !authenticatedUser.isAdmin()) {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Erro! Para efetuar esta ação deve estar autenticado em uma conta de administrador!");
                        break;
                    }

                    String type = in.readUTF();
                    String host = in.readUTF();
                    int port = in.readInt();
                    int maxConcurrency = in.readInt();

                    success = this.agentManager.addAgent(type,host,port,maxConcurrency);

                    if(success)
                        out.writeByte(OP_CODES.STATUS_SUCCESS);
                    else {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Não foi possível adicionar o agente!");
                    }
                    break;

                case OP_CODES.OP_REMOVE_AGENT:
                    if(authenticatedUser == null || !authenticatedUser.isAdmin()) {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Erro! Para efetuar esta ação deve estar autenticado em uma conta de administrador!");
                        break;
                    }

                    int agent_id = in.readInt();

                    success = this.agentManager.removeAgent(agent_id);

                    if(success)
                        out.writeByte(OP_CODES.STATUS_SUCCESS);
                    else {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Não foi possível remover o agente!");
                    }
                    break;

                case OP_CODES.OP_RESET_WINDOW:
                    if(authenticatedUser == null || !authenticatedUser.isAdmin()) {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Erro! Para efetuar esta ação deve estar autenticado em uma conta de administrador!");
                        break;
                    }

                    boolean is_institution = in.readBoolean();
                    String target_name = in.readUTF();

                    success = this.userManager.resetWindow(target_name,is_institution);

                    if(success)
                        out.writeByte(OP_CODES.STATUS_SUCCESS);
                    else {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Não foi possível redefinir a janela! Nome de cliente/instituição errado");
                    }
                    break;

                case OP_CODES.OP_ADMIN_STATUS:
                    if(authenticatedUser == null || !authenticatedUser.isAdmin()) {
                        out.writeByte(OP_CODES.STATUS_ERROR);
                        out.writeUTF("Erro! Para efetuar esta ação deve estar autenticado em uma conta de administrador!");
                        break;
                    }

                    out.writeByte(OP_CODES.STATUS_SUCCESS);
                    this.userManager.serialize(out);
                    this.agentManager.serialize(out);
                    break;

                default:
                    break;
            }

            out.flush();
            this.sendReply(rcv_frame.tag, baos.toByteArray());
        } catch(IOException ignored) {}
    }

    private List<String> do_task(TaskGraph task, List<String> input) {
        int task_id = this.userManager.get_task_counter();
        this.authenticatedUser.addActiveTask(task_id);

        Map<Integer, String> steps = task.getNodes();
        List<int[]> edges = task.getEdges();

        Map<Integer, List<List<String>> > inputs = new HashMap<Integer, List<List<String>> >();
        inputs.put(task.getEntryNodeID(),new ArrayList<List<String> >());
        inputs.get(task.getEntryNodeID()).add(input);
        List<String> output = null;
        boolean finish = false;

        // Em vez desta javardice talvez seja melhor iniciar uma thread para cada etapa todas de uma vez, e cada etapa fica à espera do número correto de inputs no map inputs com uma condição
        // quando tiver o número correto de inputs, concatena-os, e faz a etapa e consome os tokens, depois adicionas o output da etapa no sítio certo do map inputs

        for(int step_id : steps.keySet()) {
                new Thread(() -> {
                    String step_type = steps.get(step_id);

                    while(inputs.get(step_id).size() < this.numInputs(step_id,edges)) {
                        // condicao de espera
                    }

                    List<String> final_input = this.concat(inputs.get(step_id));

                    // consumir tokens do cliente e instituicao algures
                    output = this.agentManager.doStep(step_type,final_input);
                    if(output == null) return; // fazer alguma coisa para terminar a tarefa e retornar null

                    this.addOutput(step_id,output,edges,inputs);

                    // acordar threads da condicao de espera
                }).start();
        }
        
        // esperar pelas threads terminarem para finalizar a tarefa com join
        this.authenticatedUser.removeActiveTask(task_id);
        return output;
    }

    private int numInputs(int step_id, List<int[]> edges) {
        
    }

    private boolean addOutput(int step_id, List<String> output, List<int[]> edges, Map<Integer,List<List<String>>> inputs) {
        boolean added = false;
        for(int[] edge : edges) {
            if(edge[0] == step_id) {
                added = true;
                if(!inputs.containsKey(edge[1])) inputs.put(edge[1],new ArrayList<List<String> >());
                inputs.get(edge[1]).add(output);
            }
        }
        return added;
    }

    private List<String> concat(List<List<String>> list) {
        List<String> res = new ArrayList<String>();
        for(List<String> ls : list) res.addAll(ls);
        return res;
    }

    private void close() {
        queueLock.lock();
        try {
            closed = true;
            hasFrames.signalAll();
        } finally {
            queueLock.unlock();
        }
        try { connection.close(); } catch (IOException ignored) {}
    }
}



public class Server {

    public static void main (String[] args) throws IOException {

        int port = 12345;
        int T = 10;    // tokens gastos por cada etapa
        int Lc = 100;  // limite de tokens por cliente
        int Li = 500;  // limite de tokens por instituicao

        for (int i = 0; i < args.length - 1; i += 2) {
            switch (args[i]) {
                case "-p":  port = Integer.parseInt(args[i + 1]); break;
                case "-T":  T    = Integer.parseInt(args[i + 1]); break;
                case "-Lc": Lc   = Integer.parseInt(args[i + 1]); break;
                case "-Li": Li   = Integer.parseInt(args[i + 1]); break;
            }
        }

        UserManager userManager = new UserManager(T, Lc, Li);
        AgentManager agentManager = new AgentManager();
        userManager.registerAdmin("admin", "admin");
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            while (true) {
                Socket socket = serverSocket.accept();
                ServerWorker worker = new ServerWorker(socket, userManager, agentManager);
                worker.start();
            }
        }
    }

}