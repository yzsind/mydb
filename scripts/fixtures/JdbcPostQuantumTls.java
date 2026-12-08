import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.Properties;

/** Probe a disposable wodenbase instance; the runner verifies the ServerHello group. */
public class JdbcPostQuantumTls {
    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    public static void main(String[] args) throws Exception {
        require(args.length == 2, "usage: JdbcPostQuantumTls <url> <TLS-version>");
        Properties properties = new Properties();
        properties.setProperty("user", "root");
        properties.setProperty("password", "root");
        properties.setProperty("connectTimeout", "5000");
        properties.setProperty("socketTimeout", "10000");
        properties.setProperty("useServerPrepStmts", "true");
        Class.forName("com.mysql.cj.jdbc.Driver");
        try (Connection connection = DriverManager.getConnection(args[0], properties);
             Statement statement = connection.createStatement()) {
            try (ResultSet rows = statement.executeQuery("SELECT 1")) {
                require(rows.next() && rows.getInt(1) == 1 && !rows.next(), "SELECT 1 failed");
            }
            try (ResultSet rows = statement.executeQuery("SHOW SESSION STATUS LIKE 'Ssl_version'")) {
                require(rows.next() && args[1].equals(rows.getString(2)), "Wrong TLS version");
            }
            try (ResultSet rows = statement.executeQuery("SHOW SESSION STATUS LIKE 'Ssl_cipher'")) {
                require(rows.next() && !rows.getString(2).isEmpty(), "Missing TLS cipher");
                System.out.println("cipher=" + rows.getString(2));
            }
            try (PreparedStatement prepared = connection.prepareStatement("SELECT ?, ?")) {
                prepared.setInt(1, 42);
                prepared.setNull(2, Types.INTEGER);
                try (ResultSet rows = prepared.executeQuery()) {
                    require(rows.next() && rows.getInt(1) == 42 && rows.getObject(2) == null
                            && !rows.next(), "Prepared statement failed");
                }
            }
            System.out.println("PASS JDBC TLS " + args[1] + ", driver="
                    + connection.getMetaData().getDriverVersion());
        }
    }
}
