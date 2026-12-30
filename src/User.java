import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.locks.*;

public class User {
    private final String username;
    private final String password;
    private final String institution;
    
    private int consumedTokens;
    private Set<Integer> activeTasks;

    private ReentrantLock lock = new ReentrantLock();
    private Condition tokensReset = lock.newCondition();
    
    public User(String username, String password, String institution) {
        this.username = username;
        this.password = password;
        this.institution = institution;
        this.consumedTokens = 0;
        this.activeTasks = new HashSet<Integer>();
    }

    public User(String username, String password, String institution, int consumedTokens, Set<Integer> activeTasks) {
        this.username = username;
        this.password = password;
        this.institution = institution;
        this.consumedTokens = consumedTokens;
        this.activeTasks = new HashSet<Integer>(activeTasks);
    }

    public String getUsername() {
        return this.username;
    }

    public int getConsumedTokens() {
        lock.lock();
        try {
            return this.consumedTokens;
        } finally {
            lock.unlock();
        }
    }

    public String getPassword() {
        return this.password;
    }

    public String getInstitution() {
        return this.institution;
    }

    public Set<Integer> getActiveTasks() {
        lock.lock();
        try {
            return new HashSet<>(this.activeTasks);
        } finally {
            lock.unlock();
        }
    }

    public void addActiveTask(int taskId) {
        lock.lock();
        try {
            this.activeTasks.add(taskId);
        } finally {
            lock.unlock();
        }
    }

    public void removeActiveTask(int taskId) {
        lock.lock();
        try {
            this.activeTasks.remove(taskId);
        } finally {
            lock.unlock();
        }
    }

    public boolean isAdmin() {
        return this.institution.equals("admins");
    }

    public void consumeTokens(int cost, int lc, Runnable onBlock, Runnable onResume) throws InterruptedException {
        lock.lock();
        try {
            boolean wasBlocked = false;
            while (this.consumedTokens + cost > lc) {
                if (!wasBlocked) {
                    wasBlocked = true;
                    onBlock.run(); // avisa o cliente antes de dormir
                }
                tokensReset.await();
            }
            this.consumedTokens += cost;
            if (wasBlocked) {
                onResume.run(); // avisa o cliente quando retoma
            }
        } finally {
            lock.unlock();
        }
    }

    public void resetTokens() {
        lock.lock();
        try {
            this.consumedTokens = 0;
            tokensReset.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public void refundTokens(int cost) {
        lock.lock();
        try {
            this.consumedTokens -= cost;
            if (this.consumedTokens < 0) {
                this.consumedTokens = 0;
            }
            tokensReset.signalAll();
        } finally {
            lock.unlock();
        }
    }
    @Override
    public String toString() {
        lock.lock();
        try {
            return "- " + this.username + " (" + this.institution + ")"
                + " | tokens: " + this.consumedTokens
                + " | tarefas ativas: " + this.activeTasks;
        } finally {
            lock.unlock();
        }
    }

    public void serialize(DataOutputStream out) throws IOException {
        lock.lock();
        try {
            out.writeUTF(this.username);
            out.writeUTF(this.password);
            out.writeUTF(this.institution);
            out.writeInt(this.consumedTokens);

            out.writeInt(this.activeTasks.size());
            for (int taskId : this.activeTasks) {
                out.writeInt(taskId);
            }
        } finally {
            lock.unlock();
        }
    }

    public static User deserialize(DataInputStream in) throws IOException {
        String username = in.readUTF();
        String password = in.readUTF();
        String institution = in.readUTF();
        int consumedTokens = in.readInt();

        int size = in.readInt();
        Set<Integer> activeTasks = new HashSet<>();
        for (int i = 0; i < size; i++) {
            activeTasks.add(in.readInt());
        }

        return new User(username, password, institution, consumedTokens, activeTasks);
    }
}
