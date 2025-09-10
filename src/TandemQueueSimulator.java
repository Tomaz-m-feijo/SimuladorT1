import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;

/**
 * Simulador de Filas em Tandem (G/G/s/K) usando agenda de eventos.
 *
 * Uso:
 *   javac TandemQueueSimulator.java
 *   java TandemQueueSimulator params.txt
 */
public class TandemQueueSimulator {

    /* ========================= RNGs ========================= */

    interface RNG { double next(); }

    /** Gerador congruencial linear (0..1). */
    static final class RandomLCG implements RNG {
        private final double a, c, m;
        private double state;
        RandomLCG(double a, double c, double m, double seed) {
            this.a = a; this.c = c; this.m = m; this.state = seed;
        }
        @Override public double next() {
            state = ((a * state) + c) % m;
            return state / m;
        }
    }

    /** Pseudo-RNG que percorre ciclicamente uma lista pré-gerada. */
    static final class RandomFromList implements RNG {
        private final double[] vals;
        private int idx = 0;
        RandomFromList(double[] vals) {
            if (vals == null || vals.length == 0)
                throw new IllegalArgumentException("randoms vazio");
            this.vals = vals;
        }
        @Override public double next() {
            double v = vals[idx];
            idx = (idx + 1) % vals.length;
            return v;
        }
    }

    /* ========================= Modelo de eventos/filas ========================= */

    enum EventKind { ARRIVAL, DEPARTURE }

    static final class Event implements Comparable<Event> {
        final double time;
        final EventKind kind;
        final QueueNode queue; // para DEPARTURE; em ARRIVAL é ignorado
        Event(double time, EventKind kind, QueueNode q) {
            this.time = time;
            this.kind = kind;
            this.queue = q;
        }
        @Override public int compareTo(Event o) {
            return Double.compare(this.time, o.time);
        }
    }

    static final class QueueNode {
        final String name;
        final int servers;
        final int maxQueueSize; // Integer.MAX_VALUE => infinito
        final int depMin, depMax; // intervalo [min, max)
        final LinkedHashMap<String, Double> out; // "EXIT" => sair do sistema
        int inQueue = 0;
        int eventsLost = 0;
        final ArrayList<Double> timesPerSize = new ArrayList<>();

        QueueNode(String name, int servers, int maxQueueSize,
                  int depMin, int depMax, LinkedHashMap<String, Double> out) {
            this.name = name;
            this.servers = servers;
            this.maxQueueSize = maxQueueSize <= 0 ? Integer.MAX_VALUE : maxQueueSize;
            this.depMin = depMin;
            this.depMax = depMax;
            this.out = out;
            this.timesPerSize.add(0.0); // inicia com 0 clientes
        }

        boolean isFull() { return inQueue >= maxQueueSize; }

        void ensureSizeBucket(int size) {
            while (timesPerSize.size() <= size) timesPerSize.add(0.0);
        }
    }

    static final class Simulator {
        final LinkedHashMap<String, QueueNode> queues = new LinkedHashMap<>();
        QueueNode startQueue;
        int arrMin, arrMax;
        RNG rng;
        final PriorityQueue<Event> agenda = new PriorityQueue<>();
        double time = 0.0;
        int randomGenerated = 0;

        void configure(List<QueueNode> nodes, String startQueueName,
                       int arrMin, int arrMax, RNG rng) {
            for (QueueNode q : nodes) queues.put(q.name, q);
            this.startQueue = queues.get(Objects.requireNonNull(startQueueName, "start_queue inválida"));
            this.arrMin = arrMin; this.arrMax = arrMax; this.rng = rng;
        }

        void start(double firstArrivalDelay) {
            scheduleArrival(firstArrivalDelay);
        }

        void step() {
            Event e = agenda.poll();
            if (e == null) return;
            if (e.kind == EventKind.ARRIVAL) processArrival(e);
            else processDeparture(e);
        }

        private void processArrival(Event e) {
            advanceTime(e.time);
            if (!startQueue.isFull()) {
                startQueue.inQueue++;
                if (startQueue.inQueue <= startQueue.servers) {
                    scheduleDeparture(startQueue);
                }
            } else {
                startQueue.eventsLost++;
            }
            scheduleArrival(null);
        }

        private void processDeparture(Event e) {
            advanceTime(e.time);
            QueueNode q = e.queue;
            q.inQueue--;
            if (q.inQueue >= q.servers) {
                scheduleDeparture(q);
            }
            QueueNode dest = chooseDestination(q);
            if (dest == null) return; // saiu do sistema
            if (!dest.isFull()) {
                dest.inQueue++;
                if (dest.inQueue <= dest.servers) {
                    scheduleDeparture(dest);
                }
            } else {
                dest.eventsLost++;
            }
        }

        private void scheduleArrival(Double explicitDelay) {
            double delay = (explicitDelay != null) ? explicitDelay : nextArrivalDelay();
            agenda.add(new Event(time + delay, EventKind.ARRIVAL, null));
        }

        private void scheduleDeparture(QueueNode q) {
            double delay = nextServiceDelay(q);
            agenda.add(new Event(time + delay, EventKind.DEPARTURE, q));
        }

        private double nextArrivalDelay() {
            randomGenerated++;
            double u = rng.next();
            return u * (arrMax - arrMin) + arrMin;
        }

        private double nextServiceDelay(QueueNode q) {
            randomGenerated++;
            double u = rng.next();
            return u * (q.depMax - q.depMin) + q.depMin;
        }

        private QueueNode chooseDestination(QueueNode q) {
            if (q.out.size() == 1) {
                Map.Entry<String,Double> only = q.out.entrySet().iterator().next();
                String dest = only.getKey();
                return "EXIT".equalsIgnoreCase(dest) ? null : queues.get(dest);
            }
            randomGenerated++;
            double x = rng.next();
            for (Map.Entry<String, Double> en : q.out.entrySet()) {
                x -= en.getValue();
                if (x <= 0) {
                    String dest = en.getKey();
                    return "EXIT".equalsIgnoreCase(dest) ? null : queues.get(dest);
                }
            }
            return null; // fallback: sai
        }

        private void advanceTime(double newTime) {
            double delta = newTime - time;
            for (QueueNode q : queues.values()) {
                q.ensureSizeBucket(q.inQueue);
                q.timesPerSize.set(q.inQueue, q.timesPerSize.get(q.inQueue) + delta);
            }
            time = newTime;
        }
    }

    /* ========================= Leitura do .txt ========================= */

    static final class Parameters {
        int randomLimit;
        boolean pregen;
        double[] randoms;      // se pregen=true
        double a, c, m, seed;  // se pregen=false
        String startQueue;
        double startTime;
        int arrMin, arrMax;
        List<QueueNode> nodes;

        static Parameters fromTxt(String path) throws Exception {
            List<String> lines = Files.readAllLines(Paths.get(path), StandardCharsets.UTF_8);

            // Globais (default)
            int randomLimit = -1;
            boolean pregen = false;
            double[] randoms = null;
            double a = 0, c = 0, m = 0, seed = 0;
            String startQueue = null;
            double startTime = 0.0;
            Integer arrMin = null, arrMax = null;

            // Filas
            List<QueueSpec> specs = new ArrayList<>();
            QueueSpec current = null;

            int lineNo = 0;
            for (String raw : lines) {
                lineNo++;
                String s = raw.trim();
                if (s.isEmpty() || s.startsWith("#") || s.startsWith(";") || s.startsWith("//")) continue;

                // Início de bloco de fila: "queue <nome>:"
                if (s.toLowerCase().startsWith("queue ") && s.endsWith(":")) {
                    if (current != null) {
                        specs.add(current);
                    }
                    String name = s.substring(6, s.length()-1).trim();
                    if (name.isEmpty()) throw new IllegalArgumentException("Nome de fila vazio (linha " + lineNo + ")");
                    current = new QueueSpec(name);
                    continue;
                }

                // key=value
                int eq = s.indexOf('=');
                if (eq < 0) throw new IllegalArgumentException("Linha inválida (sem '=') na linha " + lineNo + ": " + s);
                String key = s.substring(0, eq).trim().toLowerCase();
                String val = s.substring(eq+1).trim();

                if (current == null) {
                    // Globais
                    switch (key) {
                        case "random_limit": randomLimit = parseInt(val, lineNo); break;
                        case "pregen": pregen = parseBool(val, lineNo); break;
                        case "randoms": randoms = parseDoubleList(val, ","); break;
                        case "a": a = parseDouble(val, lineNo); break;
                        case "c": c = parseDouble(val, lineNo); break;
                        case "m": m = parseDouble(val, lineNo); break;
                        case "seed": seed = parseDouble(val, lineNo); break;
                        case "start_queue": startQueue = val; break;
                        case "start_time": startTime = parseDouble(val, lineNo); break;
                        case "arrival_range": {
                            int[] pair = parseIntPair(val, ",", lineNo);
                            arrMin = pair[0]; arrMax = pair[1];
                            break;
                        }
                        default:
                            // Chave global desconhecida: tolerar
                            break;
                    }
                } else {
                    // Campos da fila atual
                    switch (key) {
                        case "servers": current.servers = parseInt(val, lineNo); break;
                        case "max_queue_size":
                            if (val.equalsIgnoreCase("inf") || val.equalsIgnoreCase("infinite"))
                                current.maxQueueSize = Integer.MAX_VALUE;
                            else current.maxQueueSize = parseInt(val, lineNo);
                            break;
                        case "departure_range": {
                            int[] pair = parseIntPair(val, ",", lineNo);
                            current.depMin = pair[0]; current.depMax = pair[1];
                            break;
                        }
                        case "out":
                            // Sintaxe: destino:prob;destino:prob;...
                            // destino = nome da fila OU EXIT
                            List<OutPair> outs = parseOutList(val, lineNo);
                            for (OutPair op : outs) current.addOut(op.dest, op.p);
                            break;
                        default:
                            // Campo de fila desconhecido: tolerar
                            break;
                    }
                }
            }
            if (current != null) specs.add(current);

            // Validações mínimas
            if (randomLimit < 0) throw new IllegalArgumentException("random_limit não informado");
            if (startQueue == null) throw new IllegalArgumentException("start_queue não informado");
            if (arrMin == null || arrMax == null) throw new IllegalArgumentException("arrival_range não informado");

            // Monta QueueNode a partir de QueueSpec
            List<QueueNode> nodes = new ArrayList<>();
            for (QueueSpec qs : specs) {
                if (qs.servers == null) throw new IllegalArgumentException("servers não informado para " + qs.name);
                if (qs.depMin == null || qs.depMax == null)
                    throw new IllegalArgumentException("departure_range não informado para " + qs.name);
                if (qs.out.isEmpty())
                    throw new IllegalArgumentException("out não informado para " + qs.name);

                // Normaliza probabilidades de saída (se não somarem ~1)
                double sum = 0.0;
                for (double p : qs.out.values()) sum += p;
                if (Math.abs(sum - 1.0) > 1e-6 && sum > 0) {
                    for (Map.Entry<String,Double> en : qs.out.entrySet()) {
                        en.setValue(en.getValue() / sum);
                    }
                }

                nodes.add(new QueueNode(
                        qs.name,
                        qs.servers,
                        qs.maxQueueSize == null ? Integer.MAX_VALUE : qs.maxQueueSize,
                        qs.depMin, qs.depMax,
                        new LinkedHashMap<>(qs.out)
                ));
            }

            Parameters p = new Parameters();
            p.randomLimit = randomLimit;
            p.pregen = pregen;
            p.randoms = randoms;
            p.a = a; p.c = c; p.m = m; p.seed = seed;
            p.startQueue = startQueue;
            p.startTime = startTime;
            p.arrMin = arrMin; p.arrMax = arrMax;
            p.nodes = nodes;
            return p;
        }

        /* ---------- Tipos auxiliares para parsing ---------- */

        static final class QueueSpec {
            final String name;
            Integer servers;
            Integer maxQueueSize;
            Integer depMin, depMax;
            final LinkedHashMap<String,Double> out = new LinkedHashMap<>();
            QueueSpec(String name) { this.name = name; }
            void addOut(String dest, double p) {
                // Se existir, soma (permite várias linhas out= ...)
                out.put(dest, out.getOrDefault(dest, 0.0) + p);
            }
        }
        static final class OutPair {
            final String dest; final double p;
            OutPair(String d, double p) { this.dest = d; this.p = p; }
        }

        /* ---------- Helpers de parsing ---------- */

        static boolean parseBool(String v, int lineNo) {
            if (v.equalsIgnoreCase("true") || v.equalsIgnoreCase("yes")) return true;
            if (v.equalsIgnoreCase("false") || v.equalsIgnoreCase("no")) return false;
            throw new IllegalArgumentException("boolean inválido na linha " + lineNo + ": " + v);
        }
        static int parseInt(String v, int lineNo) {
            try { return Integer.parseInt(v.trim()); }
            catch (Exception e) { throw new IllegalArgumentException("int inválido na linha " + lineNo + ": " + v); }
        }
        static double parseDouble(String v, int lineNo) {
            try { return Double.parseDouble(v.trim()); }
            catch (Exception e) { throw new IllegalArgumentException("double inválido na linha " + lineNo + ": " + v); }
        }
        static double[] parseDoubleList(String v, String sep) {
            String[] parts = v.split(sep);
            double[] out = new double[parts.length];
            for (int i=0;i<parts.length;i++) out[i] = Double.parseDouble(parts[i].trim());
            return out;
        }
        static int[] parseIntPair(String v, String sep, int lineNo) {
            String[] parts = v.split(sep);
            if (parts.length != 2) throw new IllegalArgumentException("par esperado (a,b) na linha " + lineNo + ": " + v);
            return new int[]{ parseInt(parts[0].trim(), lineNo), parseInt(parts[1].trim(), lineNo) };
        }
        static List<OutPair> parseOutList(String v, int lineNo) {
            // "Q2:1.0;EXIT:0.0"  (separador ';')
            List<OutPair> list = new ArrayList<>();
            String[] parts = v.split(";");
            for (String p : parts) {
                String s = p.trim();
                if (s.isEmpty()) continue;
                int idx = s.lastIndexOf(':');
                if (idx < 0) throw new IllegalArgumentException("out inválido na linha " + lineNo + ": " + s);
                String dest = s.substring(0, idx).trim();
                String pv = s.substring(idx+1).trim();
                if (dest.isEmpty()) dest = "EXIT";
                double prob = parseDouble(pv, lineNo);
                if (prob < 0) throw new IllegalArgumentException("probabilidade negativa na linha " + lineNo);
                list.add(new OutPair(dest, prob));
            }
            if (list.isEmpty()) throw new IllegalArgumentException("out vazio na linha " + lineNo);
            return list;
        }
    }

    /* ========================= Execução e relatório ========================= */

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("Uso: java TandemQueueSimulator params.txt");
            return;
        }
        Parameters p = Parameters.fromTxt(args[0]);
        RNG rng = p.pregen
                ? new RandomFromList(p.randoms)
                : new RandomLCG(p.a, p.c, p.m, p.seed);

        Simulator sim = new Simulator();
        sim.configure(p.nodes, p.startQueue, p.arrMin, p.arrMax, rng);
        sim.start(p.startTime);

        while (sim.randomGenerated < p.randomLimit) {
            sim.step();
        }
        printResults(sim);
    }

    private static void printResults(Simulator sim) {
        System.out.printf(Locale.US, "Tempo final de simulação: %.2f%n", sim.time);

        for (QueueNode q : sim.queues.values()) {
            System.out.println("\n=== Fila: " + q.name + " ===");
            System.out.printf("%-12s %-12s %-18s%n", "Tamanho", "Tempo", "Probabilidade(%)");

            double expectedN = 0.0;
            double busyAllTime = 0.0;

            for (int i = 0; i < q.timesPerSize.size(); i++) {
                double t = q.timesPerSize.get(i);
                double p = (sim.time > 0) ? (t / sim.time) * 100.0 : 0.0;
                System.out.printf(Locale.US, "%-12d %-12.2f %-18.2f%n", i, t, p);
                expectedN += i * t;
                if (i >= q.servers) busyAllTime += t;
            }

            expectedN = (sim.time > 0) ? expectedN / sim.time : 0.0;
            double pctAllBusy = (sim.time > 0) ? (busyAllTime / sim.time) * 100.0 : 0.0;

            System.out.printf(Locale.US, "Eventos perdidos: %d%n", q.eventsLost);
            System.out.printf(Locale.US, "Média de clientes na fila (E[N]): %.3f%n", expectedN);
            System.out.printf(Locale.US, "%% do tempo com todos os servidores ocupados: %.2f%%%n", pctAllBusy);
        }
    }
}
