package universite;

import jakarta.jms.*;
import javax.naming.*;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

public class Etudiant {
  static void afficher(Message m) throws JMSException {
    if (m == null) { System.out.println("Reçu : null"); return; }
    String corps;
    if (m instanceof TextMessage t) corps = t.getText();
    else if (m instanceof MapMessage map)
      corps = map.getString("contenu") + " | priorité métier=" + map.getInt("prioriteMetier");
    else if (m instanceof ObjectMessage o) corps = String.valueOf(o.getObject());
    else if (m instanceof BytesMessage b) {
      byte[] data = new byte[(int) b.getBodyLength()];
      int n = b.readBytes(data);
      corps = n < 0 ? "" : new String(data, 0, n, StandardCharsets.UTF_8);
    } else if (m instanceof StreamMessage s) corps = s.readString() + " | valeur=" + s.readInt();
    else corps = "(corps non affiché)";
    System.out.println("Reçu : " + corps);
    System.out.println("Header : id=" + m.getJMSMessageID()
        + " | destination=" + m.getJMSDestination()
        + " | deliveryMode=" + (m.getJMSDeliveryMode() == DeliveryMode.PERSISTENT ? "PERSISTENT" : "NON_PERSISTENT")
        + " | expiration=" + m.getJMSExpiration()
        + " | redelivered=" + m.getJMSRedelivered());
    System.out.println("Properties : type=" + m.getStringProperty("type")
        + " | etudiant=" + m.getStringProperty("etudiant"));
  }

  public static void main(String[] args) throws Exception {
    if (args.length < 2) {
      System.out.println("Usage : A queue|topic|durable|shared|compete|sync|async|wait|nowait|body|ack|ack-no|unsubscribe [nombre]");
      return;
    }
    String id = args[0].toUpperCase(Locale.ROOT), mode = args[1];
    if (!id.matches("[A-Z0-9_-]+"))
      throw new IllegalArgumentException("Identifiant non valide");
    int nombre = args.length > 2 ? Integer.parseInt(args[2]) : 1;
    if (nombre < 1) throw new IllegalArgumentException("Nombre >= 1");
    boolean clientAck = mode.equals("ack") || mode.equals("ack-no");

    Context ctx = new InitialContext();
    try {
      ConnectionFactory cf = (ConnectionFactory) ctx.lookup("ConnectionFactory");
      Queue queue = (Queue) ctx.lookup("notifications");
      Topic topic = (Topic) ctx.lookup("annonces");
      try (JMSContext c = cf.createContext("admin", "admin",
          clientAck ? JMSContext.CLIENT_ACKNOWLEDGE : JMSContext.AUTO_ACKNOWLEDGE)) {
        JMSConsumer r;
        String filtre = "etudiant = '" + id + "'";
        switch (mode) {
          case "topic": r = c.createConsumer(topic); break;
          case "durable":
            c.setClientID("etudiant-" + id);
            r = c.createDurableConsumer(topic, "annonces-" + id); break;
          case "unsubscribe":
            c.setClientID("etudiant-" + id);
            c.unsubscribe("annonces-" + id);
            System.out.println("Abonnement supprimé : annonces-" + id);
            return;
          case "shared": r = c.createSharedConsumer(topic, "annonces-partagees"); break;
          case "compete": r = c.createConsumer(queue, "etudiant = 'TEST'"); break;
          case "queue": case "sync": case "async": case "wait": case "nowait":
          case "body": case "ack": case "ack-no": r = c.createConsumer(queue, filtre); break;
          default: throw new IllegalArgumentException("Mode inconnu : " + mode);
        }
        System.out.println("Étudiant " + id + " en attente (" + mode + ")...");

        if (mode.equals("async")) {
          r.setMessageListener(m -> {
            try {
              System.out.println("[ASYNC] onMessage");
              afficher(m);
            } catch (JMSException ex) { throw new RuntimeException(ex); }
          });
          System.out.println("[ASYNC] Listener enregistré.");
          // Le contexte reste ouvert pendant 60 secondes.
          for (int i = 1; i <= 60; i++) {
            System.out.println("[ASYNC] Thread principal libre... " + i);
            Thread.sleep(1000);
          }
          return;
        }
        if (mode.equals("body")) {
          String texte = r.receiveBody(String.class, 60000);
          System.out.println("Reçu : " + texte);
          return;
        }
        for (int i = 0; i < nombre; i++) {
          if (mode.equals("sync")) System.out.println("[SYNC] receive() appelé : attente...");
          Message m;
          if (mode.equals("wait")) m = r.receive(); // attente indéfinie
          else if (mode.equals("nowait")) m = r.receiveNoWait(); // immédiat
          else m = r.receive(60000); // timeout de 60 s
          if (mode.equals("sync")) System.out.println("[SYNC] Fin de l'attente");
          afficher(m);
          if (m == null) break;
          if (mode.equals("ack")) {
            m.acknowledge();
            System.out.println("ACK explicite envoyé.");
          } else if (mode.equals("ack-no")) {
            System.out.println("Aucun ACK : fermeture, message à redélivrer.");
            break;
          }
        }
      }
    } finally { ctx.close(); }
  }
}