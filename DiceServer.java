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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

/**
 * オンライン対戦試作 v5「ダイス勝負アリーナ」。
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
            } else if (method.equals("GET") && path.startsWith("/img/")) {
                String name = path.substring(5);
                InputStream res = (name.contains("..") || name.contains("/")) ? null
                        : DiceServer.class.getResourceAsStream("/img/" + name);
                if (res == null) { writeHttp(out, 404, "text/plain", "not found".getBytes(StandardCharsets.UTF_8)); }
                else {
                    String type = name.endsWith(".png") ? "image/png" : name.endsWith(".webp") ? "image/webp" : "application/octet-stream";
                    writeHttpCached(out, type, res.readAllBytes());
                }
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

    static void writeHttpCached(OutputStream out, String type, byte[] body) throws IOException {
        String head = "HTTP/1.1 200 OK\r\n"
                + "Content-Type: " + type + "\r\n"
                + "Content-Length: " + body.length + "\r\n"
                + "Cache-Control: public, max-age=604800\r\n"
                + "Connection: close\r\n\r\n";
        out.write(head.getBytes(StandardCharsets.UTF_8));
        out.write(body);
        out.flush();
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
                case "/api/room/create": json = createRoom(q.get("features")); break;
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

    // ---------- ゲームロジック v5（人間種のみ×核システム最大盛り） ----------

    static class Skill {
        String id, name, type, effect, desc;
        int range, dice, bonus, cd;
        Skill(String id, String name, String type, int range, int dice, int bonus, int cd, String effect, String desc) {
            this.id = id; this.name = name; this.type = type; this.range = range;
            this.dice = dice; this.bonus = bonus; this.cd = cd; this.effect = effect; this.desc = desc;
        }
    }

    static final Map<String, Skill> SKILLS = new HashMap<>();
    static final String[] NORMAL_POOL = {"power", "snipe", "combo", "heal", "drain", "rush", "push"};
    static final String[] EVO_POOL = {"e_power", "e_combo", "e_heal", "e_snipe"};
    static final String[] GEM_POOL = {"g_atk", "g_rng", "g_heal", "g_hp", "g_dice"};
    static final Map<String, String> GEM_NAMES = Map.of(
            "g_atk", "攻撃ジェム（ダメージ+2）", "g_rng", "射程ジェム（射程+1）",
            "g_heal", "回復ジェム（回復+3）", "g_hp", "体力ジェム（最大HP+4）",
            "g_dice", "連撃ジェム（2個ダイス+1個）");
    static final Map<String, String> BLESSINGS = Map.of(
            "none", "祝福なし", "small", "小目の加護", "mid", "中目の加護",
            "big", "大出目の加護", "pair", "ゾロ目の加護", "even", "偶数の加護", "odd", "奇数の加護");

    static {
        SKILLS.put("atk",    new Skill("atk", "通常攻撃", "phys", 2, 1, 0, 0, "dmg", "射程2・1d"));
        SKILLS.put("power",  new Skill("power", "強撃", "phys", 1, 1, 2, 2, "dmg", "射程1・1d+2・CD2"));
        SKILLS.put("snipe",  new Skill("snipe", "狙撃", "phys", 4, 1, 0, 1, "dmg", "射程4・1d・CD1"));
        SKILLS.put("combo",  new Skill("combo", "連撃", "phys", 2, 2, 0, 3, "dmg", "射程2・2d・CD3"));
        SKILLS.put("heal",   new Skill("heal", "回復", "magic", 0, 1, 0, 3, "heal", "自分を1d回復・CD3"));
        SKILLS.put("drain",  new Skill("drain", "吸収", "magic", 2, 1, 0, 3, "drain", "射程2・1d、与ダメ半分回復・CD3"));
        SKILLS.put("rush",   new Skill("rush", "突進斬り", "phys", 1, 1, 0, 2, "rush", "相手へ1マス寄って射程1・1d・CD2"));
        SKILLS.put("push",   new Skill("push", "押し出し", "phys", 2, 1, 0, 2, "push", "射程2・1d、命中で相手を1マス押す・CD2"));
        SKILLS.put("e_power", new Skill("e_power", "進化・剛撃", "phys", 1, 1, 3, 2, "dmg", "射程1・1d+3・CD2"));
        SKILLS.put("e_combo", new Skill("e_combo", "進化・連撃改", "phys", 2, 2, 1, 3, "dmg", "射程2・2d+1・CD3"));
        SKILLS.put("e_heal",  new Skill("e_heal", "進化・大回復", "magic", 0, 2, 0, 4, "heal", "自分を2d回復・CD4"));
        SKILLS.put("e_snipe", new Skill("e_snipe", "進化・狙撃改", "phys", 5, 1, 2, 2, "dmg", "射程5・1d+2・CD2"));
    }

    static class Features {
        boolean blessing = true, chest = true, skills = true, evolution = true, commands = true;
        static Features parse(String csv) {
            Features f = new Features();
            if (csv == null) return f;
            // 空文字＝全部OFFとして解釈する（nullの時だけ全部ONのデフォルト）
            f.blessing = false; f.chest = false; f.skills = false; f.evolution = false; f.commands = false;
            f.blessing = csv.contains("blessing"); f.chest = csv.contains("chest");
            f.skills = csv.contains("skills"); f.evolution = csv.contains("evolution");
            f.commands = csv.contains("commands");
            return f;
        }
        String json() {
            return "{\"blessing\":" + blessing + ",\"chest\":" + chest + ",\"skills\":" + skills
                    + ",\"evolution\":" + evolution + ",\"commands\":" + commands + "}";
        }
    }

    static class V5Player extends Player {
        String blessing = null;
        List<String> skills = new ArrayList<>();
        Map<String, Integer> cds = new HashMap<>();
        List<String> gems = new ArrayList<>();
        int stage = 1;
        int secured = 0;
        int pickStep = -1;              // 0=進化スキル選択中 1=通常スキル選択中 2=完了
        List<String> offers = new ArrayList<>();
        boolean rewardPick = false;     // 勝利報酬のピック待ち
        String stance = null;           // counter / reflect
    }

    static class V5Room extends Room {
        Features features = new Features();
        List<int[]> chests = new ArrayList<>();
        String roundWinner = "";        // 直近ラウンドの勝者名（引き分けは ""）
    }

    static String createRoom() { return createRoom(null); }

    static String createRoom(String featuresCsv) {
        String code;
        do { code = makeCode(); } while (rooms.containsKey(code));
        V5Room r = new V5Room();
        r.code = code;
        if (featuresCsv != null) r.features = Features.parse(featuresCsv);
        r.p1 = newV5Player("プレイヤー1");
        rooms.put(code, r);
        resetPositions(r);
        return "{\"ok\":true,\"code\":\"" + code + "\",\"token\":\"" + r.p1.token + "\",\"name\":\"" + r.p1.name + "\"}";
    }

    static V5Player newV5Player(String name) {
        V5Player p = new V5Player();
        p.token = UUID.randomUUID().toString();
        p.name = name;
        p.skills.add("atk");
        return p;
    }

    /** クイックマッチ：待機中の部屋があれば入り、なければ自分が待機する。 */
    static String quickMatch() {
        long now = System.currentTimeMillis();
        for (Room r : rooms.values()) {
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
        Room base = rooms.get(code == null ? "" : code.toUpperCase());
        if (base == null) return err("部屋が見つかりません");
        if (base.p2 != null) return err("部屋は満員です");
        V5Room r = (V5Room) base;
        r.p2 = newV5Player("プレイヤー2");
        resetPositions(r);
        resetChests(r);
        touch(r);
        if (r.features.blessing) r.phase = "blessing";
        else setupPicks(r);
        return "{\"ok\":true,\"code\":\"" + r.code + "\",\"token\":\"" + r.p2.token + "\",\"name\":\"" + r.p2.name + "\"}";
    }

    static void resetChests(V5Room r) {
        r.chests.clear();
        if (!r.features.chest) return;
        r.chests.add(new int[]{3, 1});
        r.chests.add(new int[]{4, 2});
        r.chests.add(new int[]{3, 3});
    }

    static int maxHp(Player p) {
        V5Player v = (V5Player) p;
        int hp = MAX_HP + (v.stage - 1) * 4;
        if (v.gems.contains("g_hp")) hp += 4;
        return hp;
    }

    static void resetPositions(Room r) {
        r.p1.x = 0; r.p1.y = 2; r.p1.hp = maxHp(r.p1);
        if (r.p2 != null) { r.p2.x = W - 1; r.p2.y = 2; r.p2.hp = maxHp(r.p2); }
    }

    static void setupPicks(V5Room r) {
        if (!r.features.skills) { startChoosing(r); return; }
        r.phase = "pick";
        for (Player base : new Player[]{r.p1, r.p2}) {
            V5Player p = (V5Player) base;
            p.pickStep = 0;
            p.offers = drawOffers(EVO_POOL, p.skills, 2);
        }
    }

    static List<String> drawOffers(String[] pool, List<String> owned, int n) {
        List<String> cand = new ArrayList<>();
        for (String id : pool) if (!owned.contains(id)) cand.add(id);
        Collections.shuffle(cand, random);
        return new ArrayList<>(cand.subList(0, Math.min(n, cand.size())));
    }

    static String action(String code, String token, String act) {
        Room base = findRoom(code);
        if (base == null) return err("部屋が見つかりません");
        Player meBase = findPlayer(base, token);
        if (meBase == null) return err("プレイヤーが見つかりません");
        touch(base);
        V5Room r = (V5Room) base;
        V5Player me = (V5Player) meBase;
        if (act == null) return state(code, token);

        if (r.phase.equals("blessing") && act.startsWith("bless:")) {
            String b = act.substring(6);
            if (!BLESSINGS.containsKey(b)) return err("祝福が不正です");
            if (me.blessing != null) return state(code, token);
            me.blessing = b;
            V5Player op = (V5Player) (me == r.p1 ? r.p2 : r.p1);
            if (op.blessing != null) setupPicks(r);
            return state(code, token);
        }
        if ((r.phase.equals("pick") || r.phase.equals("reward")) && act.startsWith("pick:")) {
            String id = act.substring(5);
            if (!me.offers.contains(id)) return err("そのスキルは選べません");
            me.skills.add(id);
            me.offers = new ArrayList<>();
            if (r.phase.equals("reward")) {
                me.rewardPick = false;
                startNextRound(r);
            } else if (me.pickStep == 0) {
                me.pickStep = 1;
                me.offers = drawOffers(NORMAL_POOL, me.skills, 2);
            } else {
                me.pickStep = 2;
                V5Player op = (V5Player) (me == r.p1 ? r.p2 : r.p1);
                if (op.pickStep == 2 || op.pickStep == -1) { r.turn = 1; startChoosing(r); }
            }
            return state(code, token);
        }
        if (!r.phase.equals("choosing")) return state(code, token);
        if (me.action != null) return state(code, token); // 選び直し不可

        if (act.startsWith("skill:")) {
            String id = act.substring(6);
            if (!r.features.skills && !id.equals("atk")) return err("スキルは無効です");
            if (!me.skills.contains(id)) return err("持っていないスキルです");
            if (cdLeft(me, id) > 0) return err("クールダウン中です");
            me.action = act;
        } else if (act.startsWith("dash:")) {
            if (!r.features.commands) return err("ダッシュは無効です");
            if (cdLeft(me, "dash") > 0) return err("クールダウン中です");
            me.action = act;
        } else if (act.equals("counter") || act.equals("reflect")) {
            if (!r.features.commands) return err("そのコマンドは無効です");
            if (cdLeft(me, act) > 0) return err("クールダウン中です");
            me.action = act;
        } else if (act.startsWith("move:")) {
            me.action = act;
        } else {
            return err("行動が不正です");
        }
        V5Player op = (V5Player) (me == r.p1 ? r.p2 : r.p1);
        if (op.action != null) resolve(r);
        return state(code, token);
    }

    static int cdLeft(V5Player p, String key) { return p.cds.getOrDefault(key, 0); }

    static void setCd(V5Player p, String key, int v) { if (v <= 0) p.cds.remove(key); else p.cds.put(key, v); }

    // 祝福で重み付けしたダイスを1個振る
    static int rollDie(V5Player p) {
        int[] favored = favoredFaces(p.blessing);
        double total = 0; double[] w = new double[7];
        for (int f = 1; f <= 6; f++) { w[f] = contains(favored, f) ? 2.5 : 1.0; total += w[f]; }
        double x = random.nextDouble() * total;
        for (int f = 1; f <= 6; f++) { x -= w[f]; if (x < 0) return f; }
        return 6;
    }

    static int[] rollDice(V5Player p, int n) {
        int[] faces = new int[n];
        for (int i = 0; i < n; i++) {
            if (i > 0 && "pair".equals(p.blessing)) {
                // ゾロ目の加護：2個目以降は1個目と同目を重くする
                double total = 0; double[] w = new double[7];
                for (int f = 1; f <= 6; f++) { w[f] = (f == faces[0]) ? 2.5 : 1.0; total += w[f]; }
                double x = random.nextDouble() * total;
                faces[i] = 6;
                for (int f = 1; f <= 6; f++) { x -= w[f]; if (x < 0) { faces[i] = f; break; } }
            } else faces[i] = rollDie(p);
        }
        return faces;
    }

    static int[] favoredFaces(String blessing) {
        if (blessing == null) return new int[0];
        switch (blessing) {
            case "small": return new int[]{1, 2};
            case "mid": return new int[]{3, 4};
            case "big": return new int[]{5, 6};
            case "even": return new int[]{2, 4, 6};
            case "odd": return new int[]{1, 3, 5};
            default: return new int[0];
        }
    }

    static boolean contains(int[] arr, int v) { for (int x : arr) if (x == v) return true; return false; }

    static class AttackResult { int dmg = 0; String text = ""; boolean hit = false; Skill skill; int[] faces; }

    static AttackResult calcAttack(V5Room r, V5Player atk, V5Player def) {
        AttackResult res = new AttackResult();
        String id = atk.action.substring(6);
        Skill sk = SKILLS.get(id);
        res.skill = sk;
        int range = sk.range + (atk.gems.contains("g_rng") && sk.range > 0 ? 1 : 0);
        int dist = Math.abs(atk.x - def.x) + Math.abs(atk.y - def.y);
        if (sk.effect.equals("heal")) {
            int dice = sk.dice;
            res.faces = rollDice(atk, dice);
            int sum = sk.bonus + (atk.stage - 1);
            for (int f : res.faces) sum += f;
            if (atk.gems.contains("g_heal")) sum += 3;
            res.dmg = -sum; // 負＝回復
            res.hit = true;
            res.text = atk.name + "の" + sk.name + "！出目" + facesText(res.faces) + "で" + sum + "回復。";
            return res;
        }
        if (dist > range) {
            res.text = atk.name + "の" + sk.name + "は届かなかった。";
            return res;
        }
        int dice = sk.dice + ((atk.gems.contains("g_dice") && sk.dice >= 2) ? 1 : 0);
        res.faces = rollDice(atk, dice);
        int sum = sk.bonus + (atk.stage - 1);
        for (int f : res.faces) sum += f;
        if (atk.gems.contains("g_atk")) sum += 2;
        // ゾロ目ボーナス（2個以上で全同目）
        boolean allSame = res.faces.length >= 2;
        for (int f : res.faces) if (f != res.faces[0]) allSame = false;
        String note = "";
        if (allSame) { sum = (int) Math.ceil(sum * 1.5); note = "ゾロ目でダメージ1.5倍！"; }
        else if (atk.blessing != null && !atk.blessing.equals("none")) {
            // 祝福デメリット：寄せが外れたらダメージ-10%
            boolean anyFavored;
            if (atk.blessing.equals("pair")) anyFavored = false; // 1個ダイスでは発動しない
            else { anyFavored = false; for (int f : res.faces) if (contains(favoredFaces(atk.blessing), f)) anyFavored = true; }
            if (atk.blessing.equals("pair")) { if (res.faces.length >= 2) { sum = (int) (sum * 0.9); note = "ゾロ目でなく祝福の反動-10%。"; } }
            else if (!anyFavored) { sum = (int) (sum * 0.9); note = "祝福の寄せが外れて-10%。"; }
        }
        res.dmg = sum;
        res.hit = true;
        res.text = atk.name + "の" + sk.name + "！出目" + facesText(res.faces) + "で" + sum + "ダメージ。" + note;
        return res;
    }

    static String facesText(int[] faces) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < faces.length; i++) { if (i > 0) sb.append("+"); sb.append(faces[i]); }
        return sb.toString();
    }

    static void resolve(V5Room r) {
        V5Player p1 = (V5Player) r.p1, p2 = (V5Player) r.p2;
        StringBuilder log = new StringBuilder();
        // スタンス確定
        p1.stance = p1.action != null && (p1.action.equals("counter") || p1.action.equals("reflect")) ? p1.action : null;
        p2.stance = p2.action != null && (p2.action.equals("counter") || p2.action.equals("reflect")) ? p2.action : null;
        if (p1.stance != null) log.append(p1.name).append("は").append(p1.stance.equals("counter") ? "カウンター" : "反射").append("の構え。");
        if (p2.stance != null) log.append(p2.name).append("は").append(p2.stance.equals("counter") ? "カウンター" : "反射").append("の構え。");

        // 1) 移動（ダッシュ・突進の寄りを含む）を同時解決
        int[] d1 = destOf(r, p1, p2);
        int[] d2 = destOf(r, p2, p1);
        boolean swap = d1[0] == p2.x && d1[1] == p2.y && d2[0] == p1.x && d2[1] == p1.y;
        boolean sameDest = d1[0] == d2[0] && d1[1] == d2[1];
        if (!swap && !sameDest) {
            if (isMoveLike(p1)) log.append(p1.name).append("は移動。");
            p1.x = d1[0]; p1.y = d1[1];
            if (isMoveLike(p2)) log.append(p2.name).append("は移動。");
            p2.x = d2[0]; p2.y = d2[1];
        } else {
            log.append("動きがぶつかって、どちらもその場に残った。");
        }
        // 宝箱の確保
        if (r.features.chest) { pickupChest(r, p1, log); pickupChest(r, p2, log); }

        // 2) 攻撃を同時計算
        AttackResult a1 = (p1.action != null && p1.action.startsWith("skill:")) ? calcAttack(r, p1, p2) : null;
        AttackResult a2 = (p2.action != null && p2.action.startsWith("skill:")) ? calcAttack(r, p2, p1) : null;
        int dmgToP2 = 0, dmgToP1 = 0;
        if (a1 != null) {
            log.append(a1.text);
            if (a1.hit && a1.dmg < 0) p1.hp = Math.min(maxHp(p1), p1.hp - a1.dmg);
            else if (a1.hit) {
                if ("magic".equals(a1.skill.type) && "reflect".equals(p2.stance)) {
                    dmgToP1 += a1.dmg; log.append("反射！").append(p1.name).append("に跳ね返った。");
                } else {
                    dmgToP2 += a1.dmg;
                    if (a1.skill.effect.equals("drain")) { int h = a1.dmg / 2; p1.hp = Math.min(maxHp(p1), p1.hp + h); log.append(p1.name).append("は").append(h).append("吸収回復。"); }
                    if ("phys".equals(a1.skill.type) && "counter".equals(p2.stance)) { int back = a1.dmg / 2; dmgToP1 += back; log.append("カウンターで").append(back).append("ダメージ返し。"); }
                    if (a1.skill.effect.equals("push")) pushPlayer(r, p2, p1, log);
                }
            }
        }
        if (a2 != null) {
            log.append(a2.text);
            if (a2.hit && a2.dmg < 0) p2.hp = Math.min(maxHp(p2), p2.hp - a2.dmg);
            else if (a2.hit) {
                if ("magic".equals(a2.skill.type) && "reflect".equals(p1.stance)) {
                    dmgToP2 += a2.dmg; log.append("反射！").append(p2.name).append("に跳ね返った。");
                } else {
                    dmgToP1 += a2.dmg;
                    if (a2.skill.effect.equals("drain")) { int h = a2.dmg / 2; p2.hp = Math.min(maxHp(p2), p2.hp + h); log.append(p2.name).append("は").append(h).append("吸収回復。"); }
                    if ("phys".equals(a2.skill.type) && "counter".equals(p1.stance)) { int back = a2.dmg / 2; dmgToP2 += back; log.append("カウンターで").append(back).append("ダメージ返し。"); }
                    if (a2.skill.effect.equals("push")) pushPlayer(r, p1, p2, log);
                }
            }
        }
        p1.hp -= dmgToP1;
        p2.hp -= dmgToP2;

        // 3) クールダウン：使ったものはセット、それ以外は1減らす
        applyCd(p1); applyCd(p2);

        // 4) 勝敗
        boolean ko1 = p1.hp <= 0, ko2 = p2.hp <= 0;
        if (ko1 && ko2) {
            log.append("相打ち！このラウンドは引き分け。");
            r.roundWinner = "";
            r.phase = "roundEnd";
            openChests(r, log);
        } else if (ko1 || ko2) {
            V5Player w = ko1 ? p2 : p1;
            w.score++;
            r.roundWinner = w.name;
            log.append(w.name).append("のノックアウト勝ち！");
            openChests(r, log);
            if (w.score >= WIN_SCORE) { r.phase = "finished"; r.winner = w.name; }
            else r.phase = "roundEnd";
        } else {
            r.phase = "revealed";
        }
        r.log = log.toString();
        p1.wantsNext = false; p2.wantsNext = false;
    }

    static void applyCd(V5Player p) {
        String usedKey = null; int usedCd = 0;
        if (p.action != null) {
            if (p.action.startsWith("skill:")) { String id = p.action.substring(6); usedKey = id; usedCd = SKILLS.get(id).cd; }
            else if (p.action.startsWith("dash:")) { usedKey = "dash"; usedCd = 3; }
            else if (p.action.equals("counter")) { usedKey = "counter"; usedCd = 2; }
            else if (p.action.equals("reflect")) { usedKey = "reflect"; usedCd = 2; }
        }
        List<String> keys = new ArrayList<>(p.cds.keySet());
        for (String k : keys) if (!k.equals(usedKey)) setCd(p, k, cdLeft(p, k) - 1);
        if (usedKey != null) {
            int cd = usedCd;
            if (p.gems.contains("g_heal") && false) cd = cd; // 予約
            setCd(p, usedKey, cd);
            // 使ったターンの終わりに1進める（CD1は次ターン使用可）
            setCd(p, usedKey, cd - 1);
        }
    }

    static void pickupChest(V5Room r, V5Player p, StringBuilder log) {
        for (int i = 0; i < r.chests.size(); i++) {
            int[] c = r.chests.get(i);
            if (p.x == c[0] && p.y == c[1]) {
                r.chests.remove(i);
                p.secured++;
                log.append(p.name).append("は宝箱を確保！（ラウンド終了時に開封）");
                return;
            }
        }
    }

    static void openChests(V5Room r, StringBuilder log) {
        for (Player base : new Player[]{r.p1, r.p2}) {
            V5Player p = (V5Player) base;
            while (p.secured > 0) {
                p.secured--;
                if (p.gems.size() >= 3) { log.append(p.name).append("の宝箱：ジェムがいっぱいで捨てた。"); continue; }
                String g = GEM_POOL[random.nextInt(GEM_POOL.length)];
                if (p.gems.contains(g)) { log.append(p.name).append("の宝箱：").append(GEM_NAMES.get(g)).append("…でも同じジェムは1つまで。"); continue; }
                p.gems.add(g);
                if (g.equals("g_hp")) p.hp += 4;
                log.append(p.name).append("の宝箱から").append(GEM_NAMES.get(g)).append("を手に入れた！");
            }
        }
    }

    static void pushPlayer(V5Room r, V5Player def, V5Player atk, StringBuilder log) {
        int dx = Integer.signum(def.x - atk.x), dy = Integer.signum(def.y - atk.y);
        if (Math.abs(def.x - atk.x) >= Math.abs(def.y - atk.y)) dy = 0; else dx = 0;
        int nx = def.x + dx, ny = def.y + dy;
        if (nx < 0 || nx >= W || ny < 0 || ny >= H) return;
        if (nx == atk.x && ny == atk.y) return;
        def.x = nx; def.y = ny;
        log.append(def.name).append("は押し出された。");
    }

    static boolean isMoveLike(V5Player p) {
        return p.action != null && (p.action.startsWith("move:") || p.action.startsWith("dash:") || (p.action.startsWith("skill:") && p.action.equals("skill:rush")));
    }

    static int[] destOf(V5Room r, V5Player me, V5Player op) {
        int nx = me.x, ny = me.y;
        if (me.action == null) return new int[]{nx, ny};
        if (me.action.startsWith("move:") || me.action.startsWith("dash:")) {
            String d = me.action.substring(5);
            int steps = me.action.startsWith("dash:") ? 2 : 1;
            int dx = d.equals("left") ? -1 : d.equals("right") ? 1 : 0;
            int dy = d.equals("up") ? -1 : d.equals("down") ? 1 : 0;
            for (int i = 0; i < steps; i++) {
                int tx = nx + dx, ty = ny + dy;
                if (tx < 0 || tx >= W || ty < 0 || ty >= H) break;
                if (tx == op.x && ty == op.y) break; // 相手は跳び越えも乗りもできない
                nx = tx; ny = ty;
            }
        } else if (me.action.equals("skill:rush")) {
            // 相手の方向へ1マス寄る
            int dx = Integer.signum(op.x - me.x), dy = Integer.signum(op.y - me.y);
            int tx = me.x, ty = me.y;
            if (Math.abs(op.x - me.x) >= Math.abs(op.y - me.y)) tx += dx; else ty += dy;
            if (!(tx == op.x && ty == op.y) && tx >= 0 && tx < W && ty >= 0 && ty < H) { nx = tx; ny = ty; }
        }
        return new int[]{nx, ny};
    }

    static String next(String code, String token) {
        Room base = findRoom(code);
        if (base == null) return err("部屋が見つかりません");
        Player me = findPlayer(base, token);
        if (me == null) return err("プレイヤーが見つかりません");
        touch(base);
        V5Room r = (V5Room) base;
        me.wantsNext = true;
        if (r.p1.wantsNext && r.p2.wantsNext) {
            if (r.phase.equals("finished")) {
                // 再戦：全部リセットして祝福から
                for (Player b : new Player[]{r.p1, r.p2}) {
                    V5Player p = (V5Player) b;
                    p.score = 0; p.stage = 1; p.gems.clear(); p.cds.clear(); p.secured = 0;
                    p.skills.clear(); p.skills.add("atk"); p.blessing = null; p.pickStep = -1; p.offers.clear();
                }
                r.round = 1; r.winner = ""; r.log = ""; r.turn = 1;
                resetPositions(r); resetChests(r);
                if (r.features.blessing) r.phase = "blessing"; else setupPicks(r);
            } else if (r.phase.equals("roundEnd")) {
                // 勝利報酬ピック（スキルON・上限未満・勝者がいる場合）
                V5Player w = r.roundWinner.equals(r.p1.name) ? (V5Player) r.p1 : r.roundWinner.equals(r.p2.name) ? (V5Player) r.p2 : null;
                if (r.features.skills && w != null && w.skills.size() < 5) {
                    w.offers = drawOffers(NORMAL_POOL, w.skills, 2);
                    if (!w.offers.isEmpty()) { w.rewardPick = true; r.phase = "reward"; r.p1.wantsNext = false; r.p2.wantsNext = false; return state(code, token); }
                }
                startNextRound(r);
            } else if (r.phase.equals("revealed")) {
                r.turn++; startChoosing(r);
            }
        }
        return state(code, token);
    }

    static void startNextRound(V5Room r) {
        // 敗者は進化
        if (r.features.evolution && !r.roundWinner.isEmpty()) {
            V5Player loser = r.roundWinner.equals(r.p1.name) ? (V5Player) r.p2 : (V5Player) r.p1;
            if (loser.stage < 3) { loser.stage++; r.log = loser.name + "は進化した！（段階" + loser.stage + "：最大HP+4／ダイス+1）"; }
        }
        r.round++; r.turn = 1;
        resetPositions(r); resetChests(r);
        startChoosing(r);
    }

    static void startChoosing(Room r) {
        r.p1.action = null; r.p2.action = null;
        r.p1.die = null; r.p2.die = null;
        ((V5Player) r.p1).stance = null; ((V5Player) r.p2).stance = null;
        r.p1.wantsNext = false; r.p2.wantsNext = false;
        r.phase = "choosing";
    }

    static String state(String code, String token) {
        Room base = findRoom(code);
        if (base == null) return err("部屋が見つかりません");
        Player meBase = findPlayer(base, token);
        if (meBase == null) return err("プレイヤーが見つかりません");
        touch(base);
        V5Room r = (V5Room) base;
        V5Player me = (V5Player) meBase;
        V5Player op = (V5Player) (me == r.p1 ? r.p2 : r.p1);
        boolean bothBlessed = r.p1 != null && r.p2 != null && ((V5Player) r.p1).blessing != null && ((V5Player) r.p2).blessing != null;
        StringBuilder sb = new StringBuilder();
        sb.append("{\"ok\":true");
        sb.append(",\"phase\":\"").append(r.phase).append("\"");
        sb.append(",\"round\":").append(r.round);
        sb.append(",\"turn\":").append(r.turn);
        sb.append(",\"winScore\":").append(WIN_SCORE);
        sb.append(",\"features\":").append(r.features.json());
        sb.append(",\"log\":\"").append(r.log).append("\"");
        sb.append(",\"winner\":\"").append(r.winner).append("\"");
        sb.append(",\"chests\":[");
        for (int i = 0; i < r.chests.size(); i++) { if (i > 0) sb.append(","); sb.append("{\"x\":").append(r.chests.get(i)[0]).append(",\"y\":").append(r.chests.get(i)[1]).append("}"); }
        sb.append("]");
        sb.append(",\"youAre\":").append(me == r.p1 ? 1 : 2);
        sb.append(",\"me\":").append(playerJson(me, true, bothBlessed));
        sb.append(",\"opponent\":").append(op == null ? "null" : playerJson(op, false, bothBlessed));
        sb.append("}");
        return sb.toString();
    }

    static String playerJson(V5Player p, boolean isMe, boolean bothBlessed) {
        StringBuilder sb = new StringBuilder();
        sb.append("{\"name\":\"").append(p.name).append("\"");
        sb.append(",\"score\":").append(p.score);
        sb.append(",\"hp\":").append(Math.max(0, p.hp));
        sb.append(",\"maxHp\":").append(maxHp(p));
        sb.append(",\"x\":").append(p.x).append(",\"y\":").append(p.y);
        sb.append(",\"acted\":").append(p.action != null);
        sb.append(",\"wantsNext\":").append(p.wantsNext);
        sb.append(",\"stage\":").append(p.stage);
        sb.append(",\"secured\":").append(p.secured);
        boolean showBlessing = isMe || bothBlessed;
        sb.append(",\"blessing\":").append(showBlessing && p.blessing != null ? "\"" + p.blessing + "\"" : "null");
        sb.append(",\"blessingName\":").append(showBlessing && p.blessing != null ? "\"" + BLESSINGS.get(p.blessing) + "\"" : "null");
        sb.append(",\"gems\":[");
        for (int i = 0; i < p.gems.size(); i++) { if (i > 0) sb.append(","); sb.append("\"").append(GEM_NAMES.get(p.gems.get(i))).append("\""); }
        sb.append("]");
        sb.append(",\"skills\":[");
        for (int i = 0; i < p.skills.size(); i++) {
            Skill sk = SKILLS.get(p.skills.get(i));
            if (i > 0) sb.append(",");
            sb.append("{\"id\":\"").append(sk.id).append("\",\"name\":\"").append(sk.name)
              .append("\",\"desc\":\"").append(sk.desc).append("\",\"type\":\"").append(sk.type)
              .append("\",\"cdLeft\":").append(isMe ? cdLeft(p, sk.id) : 0).append("}");
        }
        sb.append("]");
        if (isMe) {
            sb.append(",\"offers\":[");
            for (int i = 0; i < p.offers.size(); i++) {
                Skill sk = SKILLS.get(p.offers.get(i));
                if (i > 0) sb.append(",");
                sb.append("{\"id\":\"").append(sk.id).append("\",\"name\":\"").append(sk.name).append("\",\"desc\":\"").append(sk.desc).append("\"}");
            }
            sb.append("]");
            sb.append(",\"pickStep\":").append(p.pickStep);
            sb.append(",\"dashCd\":").append(cdLeft(p, "dash"));
            sb.append(",\"counterCd\":").append(cdLeft(p, "counter"));
            sb.append(",\"reflectCd\":").append(cdLeft(p, "reflect"));
        }
        sb.append("}");
        return sb.toString();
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
