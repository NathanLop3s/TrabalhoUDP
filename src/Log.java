import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.text.SimpleDateFormat;
import java.util.Date;

public class Log {

    private static final String ARQUIVO = "log_servidor.txt";
    private static final SimpleDateFormat formato = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");

    public static synchronized void registrar(InetAddress ip, int porta, String operacao,
                                              String status, String detalhes) {
        String origem = (ip == null) ? "servidor" : ip.getHostAddress() + ":" + porta;
        String linha = "[" + formato.format(new Date()) + "] [" + origem + "] ["
                + operacao + "] [" + status + "] " + detalhes;

        System.out.println(linha); //terminal
        try (PrintWriter out = new PrintWriter(new FileWriter(ARQUIVO, true))) {
            out.println(linha);
        } catch (IOException e) {
            System.out.println("Erro ao gravar log: " + e.getMessage());
        }
    }
}
