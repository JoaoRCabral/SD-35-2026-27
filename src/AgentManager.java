import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Map.Entry;

public class AgentManager {
    private int agent_counter;

    private final Map<String,List<Integer>> step_types;
    private final Map<Integer,Agent> agents;

    AgentManager() {
        this.agent_counter = 0;
        this.step_types = new HashMap<String,List<Integer>>();
        this.agents = new HashMap<Integer,Agent>();
    }

    AgentManager(int agent_counter, Map<String,List<Integer>> step_types, Map<Integer,Agent> agents) {
        this.agent_counter = agent_counter;
        this.step_types = step_types;
        this.agents = agents;
    }

    public boolean agentExists(String step_type) {
        return step_types.containsKey(step_type) && step_types.get(step_type).size() > 0;
    }

    public List<String> doStep(String step_type, List<String> input) throws InterruptedException, IOException {
        if(!this.agentExists(step_type)) return null;
        List<Integer> agent_ids = this.step_types.get(step_type);
        Agent a = null;
        boolean foundAvailable = false;
        
        for(int id : agent_ids) {
            a = this.agents.get(id);
            if(a.isAvailable()) {
                foundAvailable = true;
                break;
            }
        }
        if(!foundAvailable) {
            Random r = new Random();
            int num = r.nextInt(agent_ids.size());
            int id = agent_ids.get(num);
            a = this.agents.get(id);
        }
        return a.doStep(input);
    }

    public boolean removeAgent(int agent_id) throws IOException {
        if(!this.agents.containsKey(agent_id)) return false;
        Agent a = this.agents.remove(agent_id);
        a.close();
        String step_type = a.getType();
        this.step_types.get(step_type).remove(Integer.valueOf(agent_id));
        return true;
    }

    public boolean addAgent(String type, String host, int port, int maxConcurrency) throws IOException {
        if(this.agentExists(host,port)) return false;
        if(!this.step_types.containsKey(type)) {
            this.step_types.put(type,new ArrayList<>());
        }
        Agent a = new Agent(agent_counter++, type, host, port, maxConcurrency);
        this.step_types.get(type).add(a.getId());
        this.agents.put(a.getId(),a);
        return true;
    }

    private boolean agentExists(String host, int port) {
        for(Agent a : this.agents.values()) {
            if(a.getHost().equals(host) && a.getPort() == port) return true;
        }
        return false;
    }

    public void serialize(DataOutputStream out) throws IOException {
        out.writeInt(this.agent_counter);

        out.writeInt(this.step_types.size());
        for (Entry<String, List<Integer>> entry : this.step_types.entrySet()) {
            out.writeUTF(entry.getKey());
            out.writeInt(entry.getValue().size());
            for(int i : entry.getValue())
                out.writeInt(i);
        }

        out.writeInt(this.agents.size());
        for (Agent a : this.agents.values())
            a.serialize(out);
    }

    public static AgentManager deserialize(DataInputStream in) throws IOException {
        int agent_counter = in.readInt();

        int step_types_size = in.readInt();
        Map<String, List<Integer>> step_types = new HashMap<>();
        for (int i = 0; i < step_types_size; i++) {
            String step_type = in.readUTF();
            int int_list_size = in.readInt();
            List<Integer> int_list = new ArrayList<>();
            for(int j = 0;j < int_list_size;j++) {
                int id = in.readInt();
                int_list.add(id);
            }
            step_types.put(step_type, int_list);
        }

        int agents_size = in.readInt();
        Map<Integer, Agent> agents = new HashMap<>();
        for (int i = 0; i < agents_size; i++){
            Agent a = Agent.deserialize(in);
            agents.put(a.getId(), a);
        }
        
        return new AgentManager(agent_counter,step_types,agents);
    }
}