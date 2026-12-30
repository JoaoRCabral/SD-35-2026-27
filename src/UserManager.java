import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

public class UserManager {
    private int task_counter;

    private final Map<String,User> users;
    private final Map<String,Institution> institutions;

    private final int tokens_per_step;
    private final int l_client;
    private final int l_institution;

    private final ReentrantLock lock = new ReentrantLock();

    UserManager(int T, int Lc, int Li) {
        this.tokens_per_step = T;
        this.l_client = Lc;
        this.l_institution = Li;
        this.users = new HashMap<String,User>();
        this.institutions = new HashMap<String,Institution>();
        this.task_counter = 0;
    }

    UserManager(int task_counter, Map<String,User> users, Map<String,Institution> institutions, int T, int Lc, int Li) {
        this.tokens_per_step = T;
        this.l_client = Lc;
        this.l_institution = Li;
        this.users = users;
        this.institutions = institutions;
        this.task_counter = task_counter;
    }

    public int get_task_counter() {
        lock.lock();
        try {
            return this.task_counter++;
        } finally {
            lock.unlock();
        }
    }

    public void set_task_counter(int counter) {
        lock.lock();
        try {
            this.task_counter = counter;
        } finally {
            lock.unlock();
        }
    }

    public int get_tokens_per_step() {
        return this.tokens_per_step;
    }

    public int get_l_client() {
        return this.l_client;
    }

    public int get_l_institution() {
        return this.l_institution;
    }

    public Map<String, User> getUsers() {
        lock.lock();
        try {
            return new HashMap<>(this.users);
        } finally {
            lock.unlock();
        }
    }

    public Map<String, Institution> getInstitutions() {
        lock.lock();
        try {
            return new HashMap<>(this.institutions);
        } finally {
            lock.unlock();
        }
    }

    public Institution getInstitution(String institution) {
        lock.lock();
        try {
            return this.institutions.get(institution);
        } finally {
            lock.unlock();
        }
    }

    public boolean registerAdmin(String username, String password) {
        return this.registerUser(username, password, "admins");
    }

    public boolean registerUser(String username, String password, String institution) {
        lock.lock();
        try {
            if(this.users.containsKey(username)) return false;
            if(!this.institutions.containsKey(institution)) {
                this.institutions.put(institution, new Institution(institution));
            }
            User user = new User(username, password, institution);
            this.users.put(username, user);
            return true;
        } finally {
            lock.unlock();
        }
    }

    public User login(String username, String password, String institution) {
        lock.lock();
        try {
            if(!this.users.containsKey(username)) return null;
            User user = this.users.get(username);
            if(user.getPassword().equals(password) && user.getInstitution().equals(institution)) return user;
            else return null;
        } finally {
            lock.unlock();
        }
    }

    public boolean resetWindow(String target_name, boolean is_institution) {
        if(is_institution) return resetWindowInstitution(target_name);
        else return resetWindowUser(target_name);
    }

    public boolean resetWindowInstitution(String target_name) {
        Institution inst;
        lock.lock();
        try {
            inst = this.institutions.get(target_name);
        } finally {
            lock.unlock();
        }
        if(inst == null) return false;
        inst.resetTokens();
        return true;
    }

    public boolean resetWindowUser(String target_name) {
        User user;
        lock.lock();
        try {
            user = this.users.get(target_name);
        } finally {
            lock.unlock();
        }
        if(user == null) return false;
        user.resetTokens();
        return true;
    }

    public void serialize(DataOutputStream out) throws IOException {
        lock.lock();
        try {
            out.writeInt(this.task_counter);

            out.writeInt(this.users.size());
            for (User u : this.users.values())
                u.serialize(out);
            out.writeInt(this.institutions.size());
            for (Institution i : this.institutions.values())
                i.serialize(out);

            out.writeInt(this.tokens_per_step);
            out.writeInt(this.l_client);
            out.writeInt(this.l_institution);
        } finally {
            lock.unlock();
        }
    }

    public static UserManager deserialize(DataInputStream in) throws IOException {
        int task_counter = in.readInt();

        int users_size = in.readInt();
        Map<String, User> users = new HashMap<>();
        for (int i = 0; i < users_size; i++){
            User u = User.deserialize(in);
            users.put(u.getUsername(), u);
        }

        int institutions_size = in.readInt();
        Map<String, Institution> institutions = new HashMap<>();
        for (int i = 0; i < institutions_size; i++){
            Institution ins = Institution.deserialize(in);
            institutions.put(ins.getName(), ins);
        }

        int tokens_per_step = in.readInt();
        int l_client = in.readInt();
        int l_institution = in.readInt();

        return new UserManager(task_counter, users, institutions, tokens_per_step, l_client, l_institution);
    }
}