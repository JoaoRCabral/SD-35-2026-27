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

    public User(String username, String password, String institution, int consumedTokens,
                Set<Integer> activeTasks) {
        this.username = username;
        this.password = password;
        this.institution = institution;
        this.consumedTokens = consumedTokens;
        this.activeTasks = new HashSet<Integer>(activeTasks);
    }

    public String getUsername() {
        lock.lock();
        try {
            return this.username;
        } finally {
            lock.unlock();
        }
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
        lock.lock();
        try {
            return this.password;
        } finally {
            lock.unlock();
        }
    }

    public String getInstitution() {
        lock.lock();
        try {
            return this.institution;
        } finally {
            lock.unlock();
        }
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

    public boolean consumeTokens(int cost, int lc) throws InterruptedException {
        lock.lock();
        try {
            boolean wasBlocked = false;
            while (this.consumedTokens + cost > lc) {
                wasBlocked = true;
                tokensReset.await();
            }
            this.consumedTokens += cost;
            return wasBlocked;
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
