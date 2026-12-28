import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.concurrent.locks.*;

public class Institution {
    private final String name;
    
    private int consumedTokens;

    private ReentrantLock lock = new ReentrantLock();
    private Condition tokensReset = lock.newCondition();

    public Institution(String name, int consumedTokens) {
        this.name = name;
        this.consumedTokens = consumedTokens;
    }
    
    public Institution(String name) {
        this.name = name;
        this.consumedTokens = 0;
    }

    public String getName() {
        lock.lock();
        try {
            return this.name;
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

    public boolean consumeTokens(int cost, int li) throws InterruptedException {
        lock.lock();
        try {
            boolean wasBlocked = false;
            while (this.consumedTokens + cost > li) {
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

    public void serialize(DataOutputStream out) throws IOException{
        out.writeUTF(this.name);
        out.writeInt(this.consumedTokens);
    }

    public static Institution deserialize(DataInputStream in) throws IOException{
        String name = in.readUTF();
        int consumedTokens = in.readInt();
        return new Institution(name,consumedTokens);
    }
}
