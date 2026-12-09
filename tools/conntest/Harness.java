import me.lianecx.discordlinker.common.DiscordLinkerCommon;
import me.lianecx.discordlinker.common.TeamsAndGroupsBridge;
import me.lianecx.discordlinker.common.abstraction.LinkerServer;
import me.lianecx.discordlinker.common.abstraction.TeamsBridge;
import me.lianecx.discordlinker.common.abstraction.core.LinkerConfig;
import me.lianecx.discordlinker.common.abstraction.core.LinkerLogger;
import me.lianecx.discordlinker.common.abstraction.core.LinkerScheduler;
import me.lianecx.discordlinker.common.hooks.HookProvider;
import me.lianecx.discordlinker.common.network.client.ClientManager;
import me.lianecx.discordlinker.common.network.client.WebSocketDiscordClient;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

/**
 * Drives the real WebSocketDiscordClient against fakebot.mjs through proxy.py.
 * java -cp <plugin jar>;<gson>;. Harness <proxy port> <proxy control file> <scenario>
 */
public class Harness {

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.S");
    private static long t0;
    private static String control;

    static void log(String level, String message) {
        System.out.println(LocalTime.now().format(TIME) + " [plugin " + level + "] " + message.replaceAll("§.", ""));
        System.out.flush();
    }

    @SuppressWarnings("unchecked")
    static <T> T stub(Class<T> type, java.util.function.BiFunction<String, Class<?>, Object> answer) {
        return (T) Proxy.newProxyInstance(Harness.class.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
            Object a = answer.apply(method.getName(), method.getReturnType());
            if(a != null) return a;
            Class<?> r = method.getReturnType();
            if(r == boolean.class) return false;
            if(r == int.class) return 0;
            if(r == long.class) return 0L;
            if(r == String.class) return "";
            return null;
        });
    }

    static void mode(String m) throws Exception {
        Files.write(Paths.get(control), m.getBytes());
        log("TEST", "proxy -> " + m);
    }

    static void at(double seconds) throws InterruptedException {
        long wait = t0 + (long) (seconds * 1000) - System.currentTimeMillis();
        if(wait > 0) Thread.sleep(wait);
    }

    /** The atdisc build takes ConnectionSettings; upstream 4.4.1 doesn't. Reflection lets one harness test both. */
    static WebSocketDiscordClient newClient() throws Exception {
        java.util.Map<String, String> auth = Collections.singletonMap("token", "test");
        java.util.Map<String, String> query = Collections.singletonMap("version", "test");
        try {
            Class<?> settings = Class.forName("me.lianecx.discordlinker.common.network.client.ConnectionSettings");
            Object defaults = settings.getField("DEFAULTS").get(null);
            log("TEST", "client: atdisc build");
            return WebSocketDiscordClient.class.getConstructor(java.util.Map.class, java.util.Map.class, settings).newInstance(auth, query, defaults);
        }
        catch(ClassNotFoundException e) {
            log("TEST", "client: upstream build");
            return WebSocketDiscordClient.class.getConstructor(java.util.Map.class, java.util.Map.class).newInstance(auth, query);
        }
    }

    public static void main(String[] a) throws Exception {
        int port = Integer.parseInt(a[0]);
        control = a[1];
        String scenario = a[2];
        mode("ok");

        LinkerLogger logger = new LinkerLogger() {
            public void info(String m) { log("INFO", m); }
            public void warn(String m) { log("WARN", m); }
            public void error(String m) { log("ERROR", m); }
            public void debug(String m) { }
        };
        String dataDir = Files.createTempDirectory("dl-conntest").toString();
        LinkerConfig config = stub(LinkerConfig.class, (n, r) -> n.equals("getPluginVersion") ? "4.4.1-atdisc.1" : null);
        LinkerServer server = stub(LinkerServer.class, (n, r) -> n.equals("getDataFolder") ? dataDir : null);
        LinkerScheduler scheduler = stub(LinkerScheduler.class, (n, r) -> null);
        TeamsBridge teams = stub(TeamsBridge.class, (n, r) -> null);

        Constructor<DiscordLinkerCommon> ctor = DiscordLinkerCommon.class.getDeclaredConstructor(
                LinkerLogger.class, LinkerConfig.class, LinkerServer.class, LinkerScheduler.class, TeamsAndGroupsBridge.class);
        ctor.setAccessible(true);
        DiscordLinkerCommon common = ctor.newInstance(logger, config, server, scheduler,
                new TeamsAndGroupsBridge(server, teams, new HookProvider[0]));
        Field instance = DiscordLinkerCommon.class.getDeclaredField("discordLinker");
        instance.setAccessible(true);
        instance.set(null, common);
        ClientManager.BOT_URI = URI.create("http://127.0.0.1:" + port);

        WebSocketDiscordClient client = newClient();
        t0 = System.currentTimeMillis();
        log("TEST", "connected=" + client.connect().get(15, TimeUnit.SECONDS));

        java.util.function.Consumer<String> chat = msg -> {
            log("TEST", "player says " + msg + " (socket connected=" + client.isConnected() + ")");
            client.send("chat", new Object[]{"{\"type\":\"chat\",\"player\":\"Mattow\",\"message\":\"" + msg + "\"}"});
        };

        switch(scenario) {
            case "freeze-chat": // route dies silently, someone chats into it, route is back 15 s later
                at(3); chat.accept("a1");
                at(5); mode("freeze");
                at(7); chat.accept("a2");
                at(8); chat.accept("a3");
                at(20); mode("ok");
                at(60); chat.accept("a4");
                at(70);
                break;
            case "freeze-idle": // route dies silently for 10 s while nobody chats
                at(5); mode("freeze");
                at(15); mode("ok");
                at(60); chat.accept("b1");
                at(65);
                break;
            case "reset": // connection is closed (both sides see it), chat during the gap
                at(3); chat.accept("c1");
                at(5); mode("reset");
                at(5.5); chat.accept("c2");
                at(6); chat.accept("c3");
                at(30); chat.accept("c4");
                at(35);
                break;
            case "freeze-long": // route dead for 70 s: the bot will post its message, chat must still arrive
                at(3); chat.accept("d1");
                at(5); mode("freeze");
                at(8); chat.accept("d2");
                at(40); chat.accept("d3");
                at(75); mode("ok");
                at(140); chat.accept("d4");
                at(145);
                break;
            default:
                throw new IllegalArgumentException(scenario);
        }
        log("TEST", "done");
        client.disconnect();
        System.exit(0);
    }
}
