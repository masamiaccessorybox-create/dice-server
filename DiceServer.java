import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

/**
 * オンライン対戦試作 v4「ダイス勝負アリーナ」。
 * v3までのゲームルール（8×5盤面・同時選択・HP12・先に2ラウンド・クイックマッチ）はそのままに、
 * 通信を WebSocket 化した版。相手が行動した瞬間に画面へプッシュされる。
 * 外部ライブラリなし：単一ポートで HTTP と WebSocket を受ける小さなソケットサーバーを
 * 自前で実装している（RFC 6455 のハンドシェイクとフレーム処理を含む）。
 * REST API はフォールバックとして残してある（WSが切れたらクライアントがポーリングに戻る）。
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

    // ---------- 起動と接続処理 ----------

    public static void main(String[] args) throws IOException {
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "8080"));
        startHeartbeat();
        try (ServerSocket server = new ServerSocket(port)) {
            System.out.println("DiceServer v4 (WebSocket) listening on port " + port);
            while (true) {
                Socket s = server.accept();
                Thread t = new Thread(() -> handleConnection(s));
                t.setDaemon(true);
                t.start();
            }
        }
    }

    static void handleConnection(Socket socket) {
        try {
            socket.setSoTimeout(30_000);
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream());
            OutputStream out = socket.getOutputStream();
            String head = readHead(in);
            if (head == null) { socket.close(); return; }
            String[] lines = head.split("\r\n");
            String[] req = lines[0].split(" ");
            if (req.length < 2) { socket.close(); return; }
            String method = req[0], path = req[1];
            Map<String, String> headers = new HashMap<>();
            for (int i = 1; i < lines.length; i++) {
                int c = lines[i].indexOf(':');
                if (c > 0) headers.put(lines[i].substring(0, c).trim().toLowerCase(), lines[i].substring(c + 1).trim());
            }
            if ("websocket".equalsIgnoreCase(headers.getOrDefault("upgrade", ""))) {
                handleWebSocket(socket, in, out, headers);
                return;
            }
            if (method.equals("GET") && (path.equals("/") || path.startsWith("/index.html"))) {
                InputStream res = DiceServer.class.getResourceAsStream("/index.html");
                if (res == null) { writeHttp(out, 500, "text/plain", "index.html missing".getBytes(StandardCharsets.UTF_8)); }
                else writeHttp(out, 200, "text/html; charset=utf-8", res.readAllBytes());
            } else if (method.equals("POST") && path.startsWith("/api/")) {
                byte[] body = readBody(in, headers);
                String json = routeApi(path, new String(body, StandardCharsets.UTF_8));
                writeHttp(out, 200, "application/json; charset=utf-8", json.getBytes(StandardCharsets.UTF_8));
            } else {
                writeHttp(out, 404, "text/plain", "not found".getBytes(StandardCharsets.UTF_8));
            }
            socket.close();
        } catch (Exception e) {
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    static String readHead(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        int matched = 0; // \r\n\r\n のマッチ長
        int b;
        while ((b = in.read()) != -1) {
            buf.write(b);
            if ((matched == 0 || matched == 2) && b == '\r') matched++;
            else if ((matched == 1 || matched == 3) && b == '\n') { matched++; if (matched == 4) break; }
            else matched = (b == '\r') ? 1 : 0;
            if (buf.size() > 65536) return null;
        }
        if (buf.size() == 0) return null;
        return buf.toString(StandardCharsets.UTF_8);
    }

    static byte[] readBody(InputStream in, Map<String, String> headers) throws IOException {
        String te = headers.getOrDefault("transfer-encoding", "");
        if (te.toLowerCase().contains("chunked")) {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            while (true) {
                String sizeLine = readLine(in);
                int size = Integer.parseInt(sizeLine.trim().split(";")[0], 16);
                if (size == 0) { readLine(in); break; }
                byte[] chunk = in.readNBytes(size);
                buf.write(chunk);
                readLine(in); // 末尾の CRLF
            }
            return buf.toByteArray();
        }
        int len = Integer.parseInt(headers.getOrDefault("content-length", "0"));
        if (len <= 0) return new byte[0];
        return in.readNBytes(len);
    }

    static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        int b, prev = -1;
        while ((b = in.read()) != -1) {
            if (prev == '\r' && b == '\n') break;
            if (prev >= 0) buf.write(prev);
            prev = b;
        }
        return buf.toString(StandardCharsets.UTF_8);
    }

    static void writeHttp(OutputStream out, int status, String type, byte[] body) throws IOException {
        String reason = status == 200 ? "OK" : status == 404 ? "Not Found" : "Error";
        String head = "HTTP/1.1 " + status + " " + reason + "\r\n"
                + "Content-Type: " + type + "\r\n"
                + "Content-Length: " + body.length + "\r\n"
                + "Access-Control-Allow-Origin: *\r\n"
                + "Connection: close\r\n\r\n";
        out.write(head.getBytes(StandardCharsets.UTF_8));
        out.write(body);
        out.flush();
    }

    static String routeApi(String path, String body) {
        Map<String, String> q = parseFlatJson(body);
        String json;
        String broadcastCode = null;
        synchronized (rooms) {
            cleanup();
            switch (path) {
                case "/api/room/create": json = createRoom(); break;
                case "/api/room/join":   json = joinRoom(q.get("code")); broadcastCode = q.get("code"); break;
                case "/api/match/quick": json = quickMatch(); broadcastCode = parseFlatJson(json).get("code"); break;
                case "/api/room/leave":  json = leave(q.get("code"), q.get("token")); broadcastCode = q.get("code"); break;
                case "/api/room/state":  json = state(q.get("code"), q.get("token")); break;
                case "/api/room/action": json = action(q.get("code"), q.get("token"), q.get("action")); broadcastCode = q.get("code"); break;
                case "/api/room/next":   json = next(q.get("code"), q.get("token")); broadcastCode = q.get("code"); break;
                default: json = err("unknown api");
            }
        }
        if (broadcastCode != null) broadcast(broadcastCode);
        return json;
    }

    // ---------- WebSocket ----------

    static class Session {
        Socket socket;
        OutputStream out;
        String code;
        String token;
        final Object lock = new Object();
        volatile boolean open = true;
    }

    static final Map<String, Set<Session>> sessionsByRoom = new ConcurrentHashMap<>();

    static void handleWebSocket(Socket socket, BufferedInputStream in, OutputStream out, Map<String, String> headers) throws Exception {
        String key = headers.get("sec-websocket-key");
        if (key == null) { socket.close(); return; }
        String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.UTF_8)));
        String resp = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n";
        out.write(resp.getBytes(StandardCharsets.UTF_8));
        out.flush();
        socket.setSoTimeout(0); // WSは長寿命接続

        Session s = new Session();
        s.socket = socket; s.out = out;
        try {
            ByteArrayOutputStream frag = null;
            while (s.open) {
                int b0 = in.read();
                if (b0 == -1) break;
                int b1 = in.read();
                if (b1 == -1) break;
                boolean fin = (b0 & 0x80) != 0;
                int opcode = b0 & 0x0F;
                boolean masked = (b1 & 0x80) != 0;
                long len = b1 & 0x7F;
                if (len == 126) len = ((long) in.read() << 8) | in.read();
                else if (len == 127) { len = 0; for (int i = 0; i < 8; i++) len = (len << 8) | in.read(); }
                if (len > 1_000_000) break;
                byte[] mask = masked ? in.readNBytes(4) : null;
                byte[] payload = in.readNBytes((int) len);
                if (masked) for (int i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];

                if (opcode == 8) break;                       // close
                else if (opcode == 9) { sendFrame(s, 10, payload); } // ping -> pong
                else if (opcode == 10) { /* pong は無視 */ }
                else if (opcode == 1 || opcode == 0) {
                    if (frag == null) frag = new ByteArrayOutputStream();
                    frag.write(payload);
                    if (fin) {
                        String text = frag.toString(StandardCharsets.UTF_8);
                        frag = null;
                        onWsMessage(s, text);
                    }
                }
            }
        } catch (Exception ignored) {
        } finally {
            s.open = false;
            if (s.code != null) {
                Set<Session> set = sessionsByRoom.get(s.code);
                if (set != null) set.remove(s);
            }
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    static void onWsMessage(Session s, String text) {
        Map<String, String> m = parseFlatJson(text);
        String type = m.get("type");
        if (type == null) return;
        if (type.equals("auth")) {
            String code = m.get("code"), token = m.get("token");
            Room r = findRoom(code);
            if (r == null || findPlayer(r, token) == null) {
                sendText(s, "{\"type\":\"error\",\"error\":\"部屋に入れませんでした\"}");
                s.open = false;
                return;
            }
            s.code = r.code; s.token = token;
            sessionsByRoom.computeIfAbsent(r.code, k -> new CopyOnWriteArraySet<>()).add(s);
            pushState(s);
        } else if (type.equals("action") && s.code != null) {
            synchronized (rooms) { action(s.code, s.token, m.get("action")); }
            broadcast(s.code);
        } else if (type.equals("next") && s.code != null) {
            synchronized (rooms) { next(s.code, s.token); }
            broadcast(s.code);
        } else if (type.equals("leave") && s.code != null) {
            synchronized (rooms) { leave(s.code, s.token); }
            broadcast(s.code);
            s.open = false;
        }
    }

    static void pushState(Session s) {
        if (s.code == null || s.token == null) return;
        String st;
        synchronized (rooms) { st = state(s.code, s.token); }
        sendText(s, "{\"type\":\"state\",\"state\":" + st + "}");
    }

    static void broadcast(String code) {
        if (code == null) return;
        Set<Session> set = sessionsByRoom.get(code.toUpperCase());
        if (set == null) return;
        for (Session s : set) if (s.open) pushState(s);
    }

    static void sendText(Session s, String text) {
        try { sendFrame(s, 1, text.getBytes(StandardCharsets.UTF_8)); }
        catch (IOException e) { s.open = false; }
    }

    static void sendFrame(Session s, int opcode, byte[] payload) throws IOException {
        synchronized (s.lock) {
            ByteArrayOutputStream head = new ByteArrayOutputStream();
            head.write(0x80 | opcode);
            if (payload.length < 126) head.write(payload.length);
            else if (payload.length < 65536) { head.write(126); head.write(payload.length >> 8); head.write(payload.length); }
            else { head.write(127); for (int i = 7; i >= 0; i--) head.write((int) (payload.length >> (8 * i)) & 0xFF); }
            s.out.write(head.toByteArray());
            s.out.write(payload);
            s.out.flush();
        }
    }

    static void startHeartbeat() {
        Thread t = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(25_000);
                    for (Set<Session> set : sessionsByRoom.values()) {
                        for (Session s : set) {
                            if (!s.open) continue;
                            try { sendFrame(s, 9, new byte[0]); }
                            catch (IOException e) { s.open = false; try { s.socket.close(); } catch (IOException ignored) {} }
                        }
                    }
                } catch (InterruptedException ignored) { return; }
            }
        });
        t.setDaemon(true);
        t.start();
    }

    // ---------- ゲームロジック（v3から変更なし） ----------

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
        resolveAttack(r, r.p1, r.p2, log);
        resolveAttack(r, r.p2, r.p1, log);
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
            if (nx < 0 || nx >= W || ny < 0 || ny >= H) { nx = me.x; ny = me.y; }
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
}
