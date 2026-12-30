import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;

/**
 * オンライン対戦試作 v2「ダイス勝負アリーナ」。
 * 8×5 の盤面で、両プレイヤーが同時に「移動（上下左右）」か「攻撃ダイス」を選び、
 * サーバーが同時解決する。攻撃は射程2以内なら命中し、出目がそのままダメージ。
 * HPが0になったらラウンド終了、先に2ラウンド取った方が勝ち。
 * 選んだ行動は両方そろうまで相手に見えない。出目と判定はすべてサーバー側。
 * 外部ライブラリなし（JDK標準のみ）。
 */
public class DiceServer {

    static final int W = 8, H = 5;
    static final int MAX_HP = 12;
    static final int RANGE = 2;
    static final int WIN_SCORE = 2;
    static final long ROOM_TTL_MS = 30L * 60 * 1000;

    static class Player {
        String token;
        String name;
        int score = 0;
        int x, y;
        int hp = MAX_HP;
        String action = null;   // "move:up" など。未選択なら null
        Integer die = null;     // 攻撃時の出目
        boolean wantsNext = false;
    }

    static class Room {
        String code;
        Player p1, p2;
        int round = 1;
        int turn = 1;
        boolean quick = false;    // クイックマッチ用の部屋か
        String phase = "waiting"; // waiting / choosing / revealed / roundEnd / finished
        String log = "";
        String winner = "";
        long lastTouched = System.currentTimeMillis();
    }

    static final Map<String, Room> rooms = new HashMap<>();
    static final SecureRandom random = new SecureRandom();

    public static void main(String[] args) throws IOException {
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "8080"));
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/", DiceServer::handle);
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        System.out.println("DiceServer v2 listening on port " + port);
    }

    static void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            if (path.equals("/") || path.equals("/index.html")) serveIndex(ex);
            else if (path.startsWith("/api/")) handleApi(ex, path);
            else send(ex, 404, "text/plain", "not found");
        } catch (Exception e) {
            e.printStackTrace();
            send(ex, 500, "text/plain", "server error: " + e.getMessage());
        }
    }

    static void serveIndex(HttpExchange ex) throws IOException {
        InputStream in = DiceServer.class.getResourceAsStream("/index.html");
        if (in == null) { send(ex, 500, "text/plain", "index.html missing"); return; }
        byte[] body = in.readAllBytes();
        ex.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
        ex.sendResponseHeaders(200, body.length);
        try (OutputStream os = ex.getResponseBody()) { os.write(body); }
    }

    static void handleApi(HttpExchange ex, String path) throws IOException {
        String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        Map<String, String> q = parseFlatJson(body);
        String json;
        synchronized (rooms) {
            cleanup();
            switch (path) {
                case "/api/room/create": json = createRoom(); break;
                case "/api/room/join":   json = joinRoom(q.get("code")); break;
                case "/api/match/quick": json = quickMatch(); break;
                case "/api/room/leave":  json = leave(q.get("code"), q.get("token")); break;
                case "/api/room/state":  json = state(q.get("code"), q.get("token")); break;
                case "/api/room/action": json = action(q.get("code"), q.get("token"), q.get("action")); break;
                case "/api/room/next":   json = next(q.get("code"), q.get("token")); break;
                default: json = err("unknown api");
            }
        }
        send(ex, 200, "application/json; charset=utf-8", json);
    }

    // ---------- ゲームロジック ----------

    static String createRoom() {
        String code;
        do { code = makeCode(); } while (rooms.containsKey(code));
        Room r = new Room();
        r.code = code;
        r.p1 = newPlayer("プレイヤー1");
        rooms.put(code, r);
        resetPositions(r);
        return "{\"ok\":true,\"code\":\"" + code + "\",\"token\":\"" + r.p1.token + "\",\"name\":\"" + r.p1.name + "\"}";
    }

    /** クイックマッチ：待機中の部屋があれば入り、なければ自分が待機する。 */
    static String quickMatch() {
        long now = System.currentTimeMillis();
        for (Room r : rooms.values()) {
            // 最終アクセスが15秒以内の部屋だけを「本当に待っている人」とみなす
            if (r.quick && r.p2 == null && now - r.lastTouched < 15_000) {
                return joinRoom(r.code);
            }
        }
        String created = createRoom();
        // createRoom の結果からコードを取り出して quick フラグを立てる
        Room r = rooms.get(parseFlatJson(created).get("code"));
        if (r != null) r.quick = true;
        return created;
    }

    /** 待機中の部屋から抜ける（部屋を消す）。対戦中の部屋はTTLで消える。 */
    static String leave(String code, String token) {
        Room r = findRoom(code);
        if (r == null) return "{\"ok\":true}";
        Player me = findPlayer(r, token);
        if (me != null && r.phase.equals("waiting")) rooms.remove(r.code);
        return "{\"ok\":true}";
    }

    static String joinRoom(String code) {
        Room r = rooms.get(code == null ? "" : code.toUpperCase());
        if (r == null) return err("部屋が見つかりません");
        if (r.p2 != null) return err("部屋は満員です");
        r.p2 = newPlayer("プレイヤー2");
        resetPositions(r);
        r.phase = "choosing";
        touch(r);
        return "{\"ok\":true,\"code\":\"" + r.code + "\",\"token\":\"" + r.p2.token + "\",\"name\":\"" + r.p2.name + "\"}";
    }

    static void resetPositions(Room r) {
        r.p1.x = 0; r.p1.y = 2; r.p1.hp = MAX_HP;
        if (r.p2 != null) { r.p2.x = W - 1; r.p2.y = 2; r.p2.hp = MAX_HP; }
    }

    static String action(String code, String token, String act) {
        Room r = findRoom(code);
        if (r == null) return err("部屋が見つかりません");
        Player me = findPlayer(r, token);
        if (me == null) return err("プレイヤーが見つかりません");
        touch(r);
        if (!r.phase.equals("choosing")) return state(code, token);
        if (me.action != null) return state(code, token); // 選び直し不可
        if (act == null || !(act.equals("attack") || act.startsWith("move:"))) return err("行動が不正です");
        me.action = act;
        if (act.equals("attack")) me.die = random.nextInt(6) + 1; // 出目はサーバーが決める
        if (r.p1.action != null && r.p2.action != null) resolve(r);
        return state(code, token);
    }

    static void resolve(Room r) {
        StringBuilder log = new StringBuilder();
        // 1) 移動を同時解決
        int[] d1 = destOf(r.p1, r.p2);
        int[] d2 = destOf(r.p2, r.p1);
        boolean swap = d1[0] == r.p2.x && d1[1] == r.p2.y && d2[0] == r.p1.x && d2[1] == r.p1.y;
        boolean sameDest = d1[0] == d2[0] && d1[1] == d2[1];
        if (!swap && !sameDest) {
            if (isMove(r.p1)) log.append(r.p1.name).append("は").append(dirName(r.p1.action)).append("へ移動。");
            r.p1.x = d1[0]; r.p1.y = d1[1];
            if (isMove(r.p2)) log.append(r.p2.name).append("は").append(dirName(r.p2.action)).append("へ移動。");
            r.p2.x = d2[0]; r.p2.y = d2[1];
        } else {
            log.append("動きがぶつかって、どちらもその場に残った。");
        }
        // 2) 攻撃を解決（移動後の位置で判定）
        resolveAttack(r, r.p1, r.p2, log);
        resolveAttack(r, r.p2, r.p1, log);
        // 3) 勝敗
        boolean ko1 = r.p1.hp <= 0, ko2 = r.p2.hp <= 0;
        if (ko1 && ko2) {
            log.append("相打ち！このラウンドは引き分け。");
            r.phase = "roundEnd";
        } else if (ko1 || ko2) {
            Player w = ko1 ? r.p2 : r.p1;
            w.score++;
            log.append(w.name).append("のノックアウト勝ち！");
            if (w.score >= WIN_SCORE) { r.phase = "finished"; r.winner = w.name; }
            else r.phase = "roundEnd";
        } else {
            r.phase = "revealed";
        }
        r.log = log.toString();
        r.p1.wantsNext = false; r.p2.wantsNext = false;
    }

    static int[] destOf(Player me, Player op) {
        int nx = me.x, ny = me.y;
        if (isMove(me)) {
            String d = me.action.substring(5);
            if (d.equals("up")) ny--;
            else if (d.equals("down")) ny++;
            else if (d.equals("left")) nx--;
            else if (d.equals("right")) nx++;
            if (nx < 0 || nx >= W || ny < 0 || ny >= H) { nx = me.x; ny = me.y; } // 盤外には出ない
        }
        return new int[]{nx, ny};
    }

    static void resolveAttack(Room r, Player atk, Player def, StringBuilder log) {
        if (!"attack".equals(atk.action)) return;
        int dist = Math.abs(atk.x - def.x) + Math.abs(atk.y - def.y);
        if (dist <= RANGE) {
            def.hp -= atk.die;
            log.append(atk.name).append("の攻撃！出目").append(atk.die).append("で").append(atk.die).append("ダメージ。");
        } else {
            log.append(atk.name).append("の攻撃は届かなかった（出目").append(atk.die).append("）。");
        }
    }

    static boolean isMove(Player p) { return p.action != null && p.action.startsWith("move:"); }

    static String dirName(String action) {
        switch (action.substring(5)) {
            case "up": return "上";
            case "down": return "下";
            case "left": return "左";
            default: return "右";
        }
    }

    static String next(String code, String token) {
        Room r = findRoom(code);
        if (r == null) return err("部屋が見つかりません");
        Player me = findPlayer(r, token);
        if (me == null) return err("プレイヤーが見つかりません");
        touch(r);
        me.wantsNext = true;
        if (r.p1.wantsNext && r.p2.wantsNext) {
            if (r.phase.equals("finished")) {
                r.p1.score = 0; r.p2.score = 0; r.round = 1; r.winner = ""; r.log = "";
                r.turn = 1; resetPositions(r); startChoosing(r);
            } else if (r.phase.equals("roundEnd")) {
                r.round++; r.turn = 1; resetPositions(r); startChoosing(r);
            } else if (r.phase.equals("revealed")) {
                r.turn++; startChoosing(r);
            }
        }
        return state(code, token);
    }

    static void startChoosing(Room r) {
        r.p1.action = null; r.p2.action = null;
        r.p1.die = null; r.p2.die = null;
        r.p1.wantsNext = false; r.p2.wantsNext = false;
        r.phase = "choosing";
    }

    static String state(String code, String token) {
        Room r = findRoom(code);
        if (r == null) return err("部屋が見つかりません");
        Player me = findPlayer(r, token);
        if (me == null) return err("プレイヤーが見つかりません");
        touch(r);
        Player op = (me == r.p1) ? r.p2 : r.p1;
        boolean show = r.phase.equals("revealed") || r.phase.equals("roundEnd") || r.phase.equals("finished");
        StringBuilder sb = new StringBuilder();
        sb.append("{\"ok\":true");
        sb.append(",\"phase\":\"").append(r.phase).append("\"");
        sb.append(",\"round\":").append(r.round);
        sb.append(",\"turn\":").append(r.turn);
        sb.append(",\"winScore\":").append(WIN_SCORE);
        sb.append(",\"maxHp\":").append(MAX_HP);
        sb.append(",\"log\":\"").append(r.log).append("\"");
        sb.append(",\"winner\":\"").append(r.winner).append("\"");
        sb.append(",\"me\":").append(playerJson(me, true));
        sb.append(",\"opponent\":").append(op == null ? "null" : playerJson(op, show));
        sb.append("}");
        return sb.toString();
    }

    static String playerJson(Player p, boolean reveal) {
        return "{\"name\":\"" + p.name + "\",\"score\":" + p.score
                + ",\"hp\":" + Math.max(0, p.hp)
                + ",\"x\":" + p.x + ",\"y\":" + p.y
                + ",\"acted\":" + (p.action != null)
                + ",\"action\":" + (reveal && p.action != null ? "\"" + p.action + "\"" : "null")
                + ",\"die\":" + (reveal && p.die != null ? p.die.toString() : "null")
                + ",\"wantsNext\":" + p.wantsNext + "}";
    }

    // ---------- ユーティリティ ----------

    static Player newPlayer(String name) {
        Player p = new Player();
        p.token = UUID.randomUUID().toString();
        p.name = name;
        return p;
    }

    static String makeCode() {
        String chars = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 6; i++) sb.append(chars.charAt(random.nextInt(chars.length())));
        return sb.toString();
    }

    static Room findRoom(String code) { return code == null ? null : rooms.get(code.toUpperCase()); }

    static Player findPlayer(Room r, String token) {
        if (token == null) return null;
        if (r.p1 != null && r.p1.token.equals(token)) return r.p1;
        if (r.p2 != null && r.p2.token.equals(token)) return r.p2;
        return null;
    }

    static void touch(Room r) { r.lastTouched = System.currentTimeMillis(); }

    static void cleanup() {
        long now = System.currentTimeMillis();
        rooms.values().removeIf(r -> now - r.lastTouched > ROOM_TTL_MS);
    }

    static String err(String msg) { return "{\"ok\":false,\"error\":\"" + msg + "\"}"; }

    static Map<String, String> parseFlatJson(String body) {
        Map<String, String> map = new HashMap<>();
        if (body == null) return map;
        body = body.trim();
        if (!body.startsWith("{")) return map;
        String inner = body.substring(1, body.lastIndexOf('}'));
        for (String part : inner.split(",")) {
            String[] kv = part.split(":", 2);
            if (kv.length == 2) map.put(kv[0].trim().replace("\"", ""), kv[1].trim().replace("\"", ""));
        }
        return map;
    }

    static void send(HttpExchange ex, int status, String type, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", type);
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) { os.write(bytes); }
    }
}
