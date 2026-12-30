import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;

public class ClientUI {

    public static void main(String[] args) {
        String host = "localhost";
        int port = 12345;

        if (args.length >= 1) host = args[0];
        if (args.length >= 2) port = Integer.parseInt(args[1]);

        try (Client client = new Client(host, port);
             Scanner sc = new Scanner(System.in)) {

            System.out.println("Ligado ao servidor " + host + ":" + port);
            boolean loggedIn = false;
            boolean isAdmin = false;

            while (true) {
                if (!loggedIn) {
                    System.out.println("\n=== MENU PRINCIPAL ===");
                    System.out.println("1. Registar utilizador");
                    System.out.println("2. Iniciar sessao (Login)");
                    System.out.println("0. Sair");
                    System.out.print("Opcao: ");
                    String op = sc.nextLine().trim();

                    switch (op) {
                        case "1":
                            System.out.print("Username: ");
                            String rUser = sc.nextLine().trim();
                            System.out.print("Password: ");
                            String rPass = sc.nextLine().trim();
                            System.out.print("Instituicao: ");
                            String rInst = sc.nextLine().trim();
                            if (client.register(rUser, rPass, rInst)) {
                                System.out.println("Registo efetuado com sucesso!");
                            }
                            break;

                        case "2":
                            System.out.print("Username: ");
                            String lUser = sc.nextLine().trim();
                            System.out.print("Password: ");
                            String lPass = sc.nextLine().trim();
                            System.out.print("Instituicao: ");
                            String lInst = sc.nextLine().trim();
                            if (client.login(lUser, lPass, lInst)) {
                                loggedIn = true;
                                isAdmin = lInst.equals("admins");
                                System.out.println("Sessao iniciada com sucesso!" + (isAdmin ? " (Modo Admin)" : ""));
                            }
                            break;

                        case "0":
                            System.out.println("A sair...");
                            return;

                        default:
                            System.out.println("Opcao invalida.");
                    }
                } else {
                    System.out.println("\n=== MENU " + (isAdmin ? "ADMINISTRADOR" : "UTILIZADOR") + " ===");
                    System.out.println("1. Submeter tarefa");
                    System.out.println("2. Consultar meu estado");
                    if (isAdmin) {
                        System.out.println("3. Adicionar agente");
                        System.out.println("4. Remover agente");
                        System.out.println("5. Repor janela de tokens (reset)");
                        System.out.println("6. Consultar estado global (Admin)");
                        System.out.println("7. Registar novo admin");
                    }
                    System.out.println("0. Sair");
                    System.out.print("Opcao: ");
                    String op = sc.nextLine().trim();

                    try {
                        switch (op) {
                            case "1":
                                submitTaskMenu(client, sc);
                                break;

                            case "2":
                                System.out.println("\n--- Estado ---");
                                System.out.println(client.getStatus());
                                break;

                            case "3":
                                if (!isAdmin) { System.out.println("Opcao invalida."); break; }
                                System.out.print("Tipo de etapa (ex: A): ");
                                String type = sc.nextLine().trim();
                                System.out.print("Host (ex: localhost): ");
                                String aHost = sc.nextLine().trim();
                                System.out.print("Porta: ");
                                int aPort = Integer.parseInt(sc.nextLine().trim());
                                System.out.print("Concorrencia maxima: ");
                                int maxConc = Integer.parseInt(sc.nextLine().trim());
                                if (client.addAgent(type, aHost, aPort, maxConc)) {
                                    System.out.println("Agente adicionado com sucesso!");
                                }
                                break;

                            case "4":
                                if (!isAdmin) { System.out.println("Opcao invalida."); break; }
                                System.out.print("ID do agente a remover: ");
                                int agentId = Integer.parseInt(sc.nextLine().trim());
                                if (client.removeAgent(agentId)) {
                                    System.out.println("Agente removido com sucesso!");
                                }
                                break;

                            case "5":
                                if (!isAdmin) { System.out.println("Opcao invalida."); break; }
                                System.out.print("Repor para (1) Cliente ou (2) Instituicao? ");
                                String tipo = sc.nextLine().trim();
                                boolean isInst = tipo.equals("2");
                                System.out.print(isInst ? "Nome da instituicao: " : "Username do cliente: ");
                                String target = sc.nextLine().trim();
                                if (client.resetWindow(isInst, target)) {
                                    System.out.println("Janela reposta com sucesso!");
                                }
                                break;

                            case "6":
                                if (!isAdmin) { System.out.println("Opcao invalida."); break; }
                                System.out.println("\n--- Estado Global (Admin) ---");
                                System.out.println(client.getAdminStatus());
                                break;

                            case "7":
                                if (!isAdmin) { System.out.println("Opcao invalida."); break; }
                                System.out.print("Username do novo admin: ");
                                String newAdmin = sc.nextLine().trim();
                                System.out.print("Password: ");
                                String newPass = sc.nextLine().trim();
                                if (client.register(newAdmin, newPass, "admins")) {
                                    System.out.println("Novo admin registado!");
                                }
                                break;

                            case "0":
                                System.out.println("A sair...");
                                return;

                            default:
                                System.out.println("Opcao invalida.");
                        }
                    } catch (NumberFormatException e) {
                        System.out.println("Erro: valor numerico invalido.");
                    } catch (IOException e) {
                        System.out.println("Erro do servidor: " + e.getMessage());
                    }
                }
            }
        } catch (IOException | InterruptedException e) {
            System.err.println("Erro de ligacao: " + e.getMessage());
        }
    }

    private static void submitTaskMenu(Client client, Scanner sc) throws IOException, InterruptedException {
        System.out.println("\n--- Submeter Tarefa (DAG) ---");

        System.out.print("ID da etapa de entrada: ");
        int entryId = Integer.parseInt(sc.nextLine().trim());
        System.out.print("ID da etapa de saida: ");
        int exitId = Integer.parseInt(sc.nextLine().trim());

        TaskGraph graph = new TaskGraph(entryId, exitId);

        System.out.print("Numero de etapas (nos): ");
        int numNodes = Integer.parseInt(sc.nextLine().trim());
        for (int i = 0; i < numNodes; i++) {
            System.out.print("ID da etapa " + (i + 1) + " (inteiro): ");
            int id = Integer.parseInt(sc.nextLine().trim());
            System.out.print("Tipo da etapa " + id + " (ex: A, B, C): ");
            String type = sc.nextLine().trim();
            graph.addNode(id, type);
        }

        System.out.print("Numero de dependencias (arestas): ");
        int numEdges = Integer.parseInt(sc.nextLine().trim());
        for (int i = 0; i < numEdges; i++) {
            System.out.print("Aresta " + (i + 1) + " - de (ID): ");
            int from = Integer.parseInt(sc.nextLine().trim());
            System.out.print("Aresta " + (i + 1) + " - para (ID): ");
            int to = Integer.parseInt(sc.nextLine().trim());
            graph.addEdge(from, to);
        }

        System.out.print("Numero de strings de input: ");
        int numInputs = Integer.parseInt(sc.nextLine().trim());
        List<String> input = new ArrayList<>();
        for (int i = 0; i < numInputs; i++) {
            System.out.print("Input " + (i + 1) + ": ");
            input.add(sc.nextLine());
        }

        System.out.println("A submeter tarefa...");
        List<String> output = client.submitTask(graph, input);
        System.out.println("Resultado da tarefa:");
        for (String s : output) {
            System.out.println("  -> " + s);
        }
    }
}