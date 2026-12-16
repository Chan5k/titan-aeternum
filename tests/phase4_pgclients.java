import java.sql.*;
import java.util.Properties;

class ClientProbe {
    public static void main(String[] args) throws Exception {
        Properties p = new Properties();
        p.setProperty("user", "titan");
        p.setProperty("password", System.getenv("LAB_PW"));
        p.setProperty("sslmode", "verify-full");
        p.setProperty("sslrootcert", System.getenv("LAB_CERT"));
        String url = "jdbc:postgresql://127.0.0.1:" + System.getenv("LAB_PORT") + "/titan";
        try (Connection db = DriverManager.getConnection(url, p);
             PreparedStatement query = db.prepareStatement("SELECT label FROM inventory WHERE id=?")) {
            query.setLong(1, 1L);
            try (ResultSet row = query.executeQuery()) {
                if (!row.next()) throw new SQLException("missing row");
                System.out.println(row.getString(1));
            }
        }
    }
}
