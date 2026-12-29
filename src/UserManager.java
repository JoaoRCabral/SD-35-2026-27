import java.util.HashMap;
import java.util.Map;

class UserManager {
    private final Map<String,User> users;
    private final Map<String,Institution> institutions;

    private final int tokens_per_step;
    private final int l_client;
    private final int l_institution;

    UserManager(int T, int Lc, int Li) {
        this.tokens_per_step = T;
        this.l_client = Lc;
        this.l_institution = Li;
        this.users = new HashMap<String,User>();
        this.institutions = new HashMap<String,Institution>();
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

    public Institution getInstitution(String institution) {
        return this.institutions.get(institution);
    }

    public boolean registerAdmin(String username, String password) {
        return this.registerUser(username, password, "admins");
    }

    public boolean registerUser(String username, String password, String institution) {
        if(this.users.containsKey(username)) return false;
        if(!this.institutions.containsKey(institution)) {
            this.institutions.put(institution,new Institution(institution));
        }
        User user = new User(username, password, institution);
        this.users.put(username,user);
        return true;
    }

    public User login(String username, String password, String institution) {
        if(!this.users.containsKey(username)) return null;
        User user = this.users.get(username);
        if(user.getPassword().equals(password) && user.getInstitution().equals(institution)) return user;
        else return null;
    }

    public boolean resetWindow(String target_name, boolean is_institution) {
        if(is_institution) return resetWindowInstitution(target_name);
        else return resetWindowUser(target_name);
    }

    public boolean resetWindowInstitution(String target_name) {
        if(!this.institutions.containsKey(target_name)) return false;
        this.institutions.get(target_name).resetTokens();
        return true;
    }

    public boolean resetWindowUser(String target_name) {
        if(!this.users.containsKey(target_name)) return false;
        this.users.get(target_name).resetTokens();
        return true;
    }
}