import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.locks.*;

public class User {
    private final String username;
    private final String password;
    private final Institution institution;
    
    private int consumedTokens;
    private Set<Integer> activeTasks;

    private ReentrantLock lock = new ReentrantLock();
    private Condition tokensReset = lock.newCondition();
    
    public User(String username, String password, Institution institution) {
        this.username = username;
        this.password = password;
        this.institution = institution;
        this.consumedTokens = 0;
        this.activeTasks = new HashSet<Integer>();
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

    public Institution getInstitution() {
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
}
