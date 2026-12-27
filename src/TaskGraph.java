import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class TaskGraph {
    private final Map<Integer, String> nodes;
    private final List<int[]> edges;
    private final int entryNodeID;
    private final int exitNodeID;

    public void addNode (int id, String type){
        this.nodes.put(id, type);
    }

    public void addEdge (int fromID, int toID){
        int[] edge = {fromID, toID};
        this.edges.add(edge);
    }

    public TaskGraph(Map<Integer, String> nodes, List<int[]> edges, int entryNodeID, int exitNodeID){
        this.nodes = nodes;
        this.edges = edges;
        this.entryNodeID = entryNodeID;
        this.exitNodeID = exitNodeID;
    }

    public TaskGraph(int entryNodeID, int exitNodeID) {
        this.nodes = new HashMap<>();
        this.edges = new ArrayList<>();
        this.entryNodeID = entryNodeID;
        this.exitNodeID = exitNodeID;
    }

    public Map<Integer, String> getNodes() {
        return new HashMap<>(this.nodes);
    }

    public List<int[]> getEdges() {
        return new ArrayList<>(this.edges);
    }

    public int getEntryNodeID() {
        return this.entryNodeID;
    }

    public int getExitNodeID() {
        return this.exitNodeID;
    }

    public void serialize(DataOutputStream out) throws IOException{
        out.writeInt(this.nodes.size());
        for (Map.Entry<Integer, String> entry : this.nodes.entrySet()){
            out.writeInt(entry.getKey());
            out.writeUTF(entry.getValue());
        }
        out.writeInt(this.edges.size());
        for (int[] edge : this.edges){
            out.writeInt(edge[0]);
            out.writeInt(edge[1]);
        }
        out.writeInt(this.entryNodeID);
        out.writeInt(this.exitNodeID);
    }

    public static TaskGraph deserialize(DataInputStream in) throws IOException{
        Map<Integer, String> nodes = new HashMap<>();
        List<int[]> edges = new ArrayList<>();
        int nodesSize = in.readInt();
        for (int i = 0; i < nodesSize; i++){
            int id = in.readInt();
            String type = in.readUTF();
            nodes.put(id, type);
        }
        int edgesSize = in.readInt();
        for (int i = 0; i < edgesSize; i++){
            int fromID = in.readInt();
            int toID = in.readInt();
            edges.add(new int[]{fromID, toID});
        }
        int entryNodeID = in.readInt();
        int exitNodeID = in.readInt();
        
        return new TaskGraph(nodes, edges, entryNodeID, exitNodeID);
    }   

}
