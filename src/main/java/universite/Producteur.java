package universite;

import jakarta.jms.*;
import javax.naming.*;
import java.nio.charset.StandardCharsets;

public class Producteur {
  public static void main(String[] args) throws Exception {
    // queue ID MESSAGE [p|np] [TTL_ms] [text|map|object|bytes|stream]
    // topic MESSAGE [p|np] [TTL_ms] [text|map|object|bytes|stream]
    if (args.length < 2 || !(args[0].equals("queue") || args[0].equals("topic"))
        || (args[0].equals("queue") && args.length < 3)) {
      System.out.println("Usage : queue A Bonjour [p|np] [TTL_ms] [type] OU topic Bonjour [p|np] [TTL_ms] [type]");
      return;
    }
    boolean isQueue = args[0].equals("queue");
    int j = isQueue ? 3 : 2;
    String contenu = args[j - 1];
    String mode = args.length > j ? args[j] : "p";
    if (!mode.equals("p") && !mode.equals("np"))
      throw new IllegalArgumentException("Mode : p ou np");
    long ttl = args.length > j + 1 ? Long.parseLong(args[j + 1]) : 0;
    String type = args.length > j + 2 ? args[j + 2] : "text";
    if (ttl < 0) throw new IllegalArgumentException("TTL doit être positif ou nul");

    Context ctx = new InitialContext();
    try {
      ConnectionFactory cf = (ConnectionFactory) ctx.lookup("ConnectionFactory");
      Queue queue = (Queue) ctx.lookup("notifications");
      Topic topic = (Topic) ctx.lookup("annonces");
      try (JMSContext c = cf.createContext("admin", "admin")) {
        JMSProducer p = c.createProducer()
            .setDeliveryMode(mode.equals("np") ? DeliveryMode.NON_PERSISTENT : DeliveryMode.PERSISTENT)
            .setTimeToLive(ttl);

        Message m;
        switch (type) {
          case "text": m = c.createTextMessage(contenu); break;
          case "map":
            MapMessage map = c.createMapMessage();
            map.setString("contenu", contenu);
            map.setInt("prioriteMetier", 1);
            m = map; break;
          case "object":
            m = c.createObjectMessage(contenu); break; // String sérialisable
          case "bytes":
            BytesMessage bytes = c.createBytesMessage();
            bytes.writeBytes(contenu.getBytes(StandardCharsets.UTF_8));
            m = bytes; break;
          case "stream":
            StreamMessage stream = c.createStreamMessage();
            stream.writeString(contenu);
            stream.writeInt(1);
            m = stream; break;
          default: throw new IllegalArgumentException("Type inconnu : " + type);
        }
        m.setStringProperty("type", "notification");
        if (isQueue) m.setStringProperty("etudiant", args[1]);
        p.send(isQueue ? queue : topic, m);
        System.out.println(isQueue ? "Envoyé à la Queue pour " + args[1]
                                   : "Annonce publiée sur le Topic");
        System.out.println("ID : " + m.getJMSMessageID()
            + " | mode : " + mode + " | TTL : " + ttl + " ms | type : " + type);
      }
    } finally { ctx.close(); }
  }
}