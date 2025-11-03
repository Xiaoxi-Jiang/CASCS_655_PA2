import java.util.*;
import java.io.*;

public class StudentNetworkSimulator extends NetworkSimulator
{
    /*
     * Predefined Constants (static member variables):
     *
     *   int MAXDATASIZE : the maximum size of the Message data and
     *                     Packet payload
     *
     *   int A           : a predefined integer that represents entity A
     *   int B           : a predefined integer that represents entity B 
     *
     * Predefined Member Methods:
     *
     *  void stopTimer(int entity): 
     *       Stops the timer running at "entity" [A or B]
     *  void startTimer(int entity, double increment): 
     *       Starts a timer running at "entity" [A or B], which will expire in
     *       "increment" time units, causing the interrupt handler to be
     *       called.  You should only call this with A.
     *  void toLayer3(int callingEntity, Packet p)
     *       Puts the packet "p" into the network from "callingEntity" [A or B]
     *  void toLayer5(String dataSent)
     *       Passes "dataSent" up to layer 5
     *  double getTime()
     *       Returns the current time in the simulator.  Might be useful for
     *       debugging.
     *  int getTraceLevel()
     *       Returns TraceLevel
     *  void printEventList()
     *       Prints the current event list to stdout.  Might be useful for
     *       debugging, but probably not.
     *
     *
     *  Predefined Classes:
     *
     *  Message: Used to encapsulate a message coming from layer 5
     *    Constructor:
     *      Message(String inputData): 
     *          creates a new Message containing "inputData"
     *    Methods:
     *      boolean setData(String inputData):
     *          sets an existing Message's data to "inputData"
     *          returns true on success, false otherwise
     *      String getData():
     *          returns the data contained in the message
     *  Packet: Used to encapsulate a packet
     *    Constructors:
     *      Packet (Packet p):
     *          creates a new Packet that is a copy of "p"
     *      Packet (int seq, int ack, int check, String newPayload)
     *          creates a new Packet with a sequence field of "seq", an
     *          ack field of "ack", a checksum field of "check", and a
     *          payload of "newPayload"
     *      Packet (int seq, int ack, int check)
     *          chreate a new Packet with a sequence field of "seq", an
     *          ack field of "ack", a checksum field of "check", and
     *          an empty payload
     *    Methods:
     *      boolean setSeqnum(int n)
     *          sets the Packet's sequence field to "n"
     *          returns true on success, false otherwise
     *      boolean setAcknum(int n)
     *          sets the Packet's ack field to "n"
     *          returns true on success, false otherwise
     *      boolean setChecksum(int n)
     *          sets the Packet's checksum to "n"
     *          returns true on success, false otherwise
     *      boolean setPayload(String newPayload)
     *          sets the Packet's payload to "newPayload"
     *          returns true on success, false otherwise
     *      int getSeqnum()
     *          returns the contents of the Packet's sequence field
     *      int getAcknum()
     *          returns the contents of the Packet's ack field
     *      int getChecksum()
     *          returns the checksum of the Packet
     *      int getPayload()
     *          returns the Packet's payload
     *
     */

    /*   Please use the following variables in your routines.
     *   int WindowSize  : the window size
     *   double RxmtInterval   : the retransmission timeout
     *   int LimitSeqNo  : when sequence number reaches this value, it wraps around
     */

    public static final int FirstSeqNo = 0;
    private int WindowSize;
    private double RxmtInterval;
    private int LimitSeqNo;
    
    // Add any necessary class variables here.  Remember, you cannot use
    // these variables to send messages error free!  They can only hold
    // state information for A or B.
    // Also add any necessary methods (e.g. checksum of a String)
    // A-side state
    private int aBase;
    private int aNextSeq;
    private Packet[] aWindowPkts;          // indexed by seqnum (mod LimitSeqNo)
    private boolean[] aInUse;              // whether slot currently used/outstanding
    private boolean[] aAcked;              // whether seq has been cumulatively ACKed
    private boolean[] aRetransmitted;      // whether this packet has ever been retransmitted
    private double[] aFirstSendTime;       // time of first/original send
    private boolean[] aCommCounted;        // whether comm time already counted
    private boolean[] aSacked;             // outstanding seq selectively ACKed
    private boolean aTimerActive;
    private int aLastCumAck;               // last cumulative ACK value seen
    private int aDupAckCount;
    private java.util.Queue<Message> aMsgQueue;

    // B-side state
    private int bRecvBase;
    private boolean[] bReceived;           // buffer flags for out-of-order within window
    private String[] bPayloadBuf;          // payloads for buffered data
    private Deque<Integer> bSackOrder;     // latest out-of-order seqs (up to 5)

    // Statistics
    private int statOriginalByA;           // original data packets sent by A
    private int statRetransByA;            // retransmissions by A
    private int statDeliveredToB;          // data packets delivered to layer 5 at B
    private int statAckByB;                // ACK packets sent by B
    private int statCorruptedArrivals;     // corrupted packets observed at A/B inputs
    private double statRttSum;             // sum of RTTs (only for non-retransmitted and not cumulatively ACKed by later pkt)
    private int statRttCount;
    private double statCommSum;            // sum of communication times (first send -> first ACK), even if retransmitted
    private int statCommCount;
    private double statPktDelaySum;        // sum of first-send to delivery-at-B delays
    private int statPktDelayCount;

    // This is the constructor.  Don't touch!
    public StudentNetworkSimulator(int numMessages,
                                   double loss,
                                   double corrupt,
                                   double avgDelay,
                                   int trace,
                                   int seed,
                                   int winsize,
                                   double delay)
    {
        super(numMessages, loss, corrupt, avgDelay, trace, seed);
	WindowSize = winsize;
	LimitSeqNo = winsize*2; // set appropriately; assumes SR here!
	RxmtInterval = delay;
    }

    
    // This routine will be called whenever the upper layer at the sender [A]
    // has a message to send.  It is the job of your protocol to insure that
    // the data in such a message is delivered in-order, and correctly, to
    // the receiving upper layer.
    protected void aOutput(Message message)
    {
        System.out.println("aOutput(): called");
        // If window is full, buffer the message (limit to 50 as suggested)
        if (!hasWindowSpace()) {
            if (aMsgQueue.size() < 50) {
                aMsgQueue.add(message);
            }
            return;
        }
        System.out.println("Upper Layer msg: "+message.getData());
        sendNewDataFromMessage(message.getData());
    }
    
    // This routine will be called whenever a packet sent from the B-side 
    // (i.e. as a result of a toLayer3() being done by a B-side procedure)
    // arrives at the A-side.  "packet" is the (possibly corrupted) packet
    // sent from the B-side.
    protected void aInput(Packet packet)
    {
        System.out.println("aInput(): called");
        if (isCorrupt(packet)) {
            statCorruptedArrivals++;
            return;
        }
        // Process SACK information if present
        int[] sackList = packet.getSack();
        if (sackList != null) {
            for (int i = 0; i < sackList.length; i++) {
                int s = sackList[i];
                if (inWindow(s, aBase, outstandingCount())) {
                    aSacked[s] = true;
                    if (!aCommCounted[s] && aInUse[s]) {
                        statCommSum += (getTime() - aFirstSendTime[s]);
                        statCommCount++;
                        aCommCounted[s] = true;
                    }
                }
            }
        }

        int ack = packet.getAcknum();

        int prevBase = aBase;
        // distance from base to ack+1 (how many new acks)
        int dist = distance(aBase, modInc(ack));
        if (dist > 0 && dist <= WindowSize) {
            // New cumulative ACK advanced the window
            for (int i = 0; i < dist; i++) {
                int s = (aBase + i) % LimitSeqNo;
                if (aInUse[s]) {
                    aAcked[s] = true;
                    aInUse[s] = false;
                    // communication time counted once per packet when first cumulatively ACKed
                    if (!aCommCounted[s]) {
                        statCommSum += (getTime() - aFirstSendTime[s]);
                        statCommCount++;
                        aCommCounted[s] = true;
                    }
                }
                // RTT: only for the packet that matches the ACK number itself, and only if not retransmitted
                if (s == ack && !aRetransmitted[s]) {
                    statRttSum += (getTime() - aFirstSendTime[s]);
                    statRttCount++;
                }
                // Clear stored packet (no longer needed)
                aWindowPkts[s] = null;
                aSacked[s] = false;
            }
            aBase = modIncBy(aBase, dist);

            // Reset duplicate ACK tracking
            aLastCumAck = ack;
            aDupAckCount = 0;

            // Manage timer: if window becomes empty, stop timer; otherwise keep
            // the existing timer running to preserve earliest timeout (match trace)
            if (outstandingCount() == 0) {
                stopATimer();
            }

            // Try to fill window from queued messages
            fillWindowFromQueue();
        } else {
            // Duplicate/old ACK
            if (outstandingCount() > 0) {
                if (ack == aLastCumAck) {
                    aDupAckCount++;
                } else {
                    // old ACK different from last seen but not advancing
                    aDupAckCount = 1;
                    aLastCumAck = ack;
                }
                // GBN with SACK: retransmit all outstanding unsacked packets
                int oc = outstandingCount();
                for (int i = 0; i < oc; i++) {
                    int s2 = (aBase + i) % LimitSeqNo;
                    if (aInUse[s2] && !aSacked[s2]) {
                        Packet p2 = aWindowPkts[s2];
                        if (p2 != null) {
                            toLayer3(A, new Packet(p2));
                            statRetransByA++;
                            aRetransmitted[s2] = true;
                        }
                    }
                }
                // For Part II trace alignment: restart timer after fast retransmit on dup ACK
                restartATimer();
            }
        }
    }
    
    // This routine will be called when A's timer expires (thus generating a 
    // timer interrupt). You'll probably want to use this routine to control 
    // the retransmission of packets. See startTimer() and stopTimer(), above,
    // for how the timer is started and stopped. 
    protected void aTimerInterrupt()
    {
        System.out.println("aTimerInterrupt(): called");
        // Timer event has fired; considered not active until we (re)start it
        aTimerActive = false;
        // Timer interrupt ignores SACK: retransmit only the first outstanding (base) packet
        if (outstandingCount() > 0) {
            int s = aBase;
            Packet p = aWindowPkts[s];
            if (p != null) {
                toLayer3(A, new Packet(p));
                statRetransByA++;
                aRetransmitted[s] = true;
            }
            restartATimer();
        } else {
            stopATimer();
        }
    }
    
    // This routine will be called once, before any of your other A-side 
    // routines are called. It can be used to do any required
    // initialization (e.g. of member variables you add to control the state
    // of entity A).
    protected void aInit()
    {
        aBase = FirstSeqNo;
        aNextSeq = FirstSeqNo;
        aTimerActive = false;
        aLastCumAck = (FirstSeqNo + LimitSeqNo - 1) % LimitSeqNo;
        aDupAckCount = 0;
        aMsgQueue = new LinkedList<Message>();

        aWindowPkts = new Packet[LimitSeqNo];
        aInUse = new boolean[LimitSeqNo];
        aAcked = new boolean[LimitSeqNo];
        aRetransmitted = new boolean[LimitSeqNo];
        aFirstSendTime = new double[LimitSeqNo];
        aCommCounted = new boolean[LimitSeqNo];
        aSacked = new boolean[LimitSeqNo];

        bRecvBase = FirstSeqNo;
        bReceived = new boolean[LimitSeqNo];
        bPayloadBuf = new String[LimitSeqNo];
        bSackOrder = new LinkedList<Integer>();

        statOriginalByA = 0;
        statRetransByA = 0;
        statDeliveredToB = 0;
        statAckByB = 0;
        statCorruptedArrivals = 0;
        statRttSum = 0.0;
        statRttCount = 0;
        statCommSum = 0.0;
        statCommCount = 0;
        statPktDelaySum = 0.0;
        statPktDelayCount = 0;
    }
    
    // This routine will be called whenever a packet sent from the B-side 
    // (i.e. as a result of a toLayer3() being done by an A-side procedure)
    // arrives at the B-side.  "packet" is the (possibly corrupted) packet
    // sent from the A-side.
    protected void bInput(Packet packet)
    {
        if (isCorrupt(packet)) {
            statCorruptedArrivals++;
            // Drop silently: do NOT send any ACK for a corrupted data packet
            return;
        }

        int seq = packet.getSeqnum();

        // Check if within receive window
        if (!inWindow(seq, bRecvBase, WindowSize)) {
            // Either duplicate (already delivered) or beyond window; send current cumulative ACK with SACK
            sendBAck((bRecvBase + LimitSeqNo - 1) % LimitSeqNo, buildSackArray());
            return;
        }

        // If new data not yet buffered
        if (!bReceived[seq]) {
            bReceived[seq] = true;
            bPayloadBuf[seq] = packet.getPayload();
            // track latest OOO arrivals (not equal to recvBase)
            if (seq != bRecvBase) {
                bSackOrder.remove(Integer.valueOf(seq));
                bSackOrder.addFirst(seq);
                while (bSackOrder.size() > 5) bSackOrder.removeLast();
            }
        }

        // If this is the next expected, deliver as much as possible
        while (bReceived[bRecvBase]) {
            // deliver to layer 5
            String pl = bPayloadBuf[bRecvBase];
            if (pl == null) pl = "";
            // Average packet delay (first send at A to delivery at B)
            statPktDelaySum += (getTime() - aFirstSendTime[bRecvBase]);
            statPktDelayCount++;
            toLayer5(pl);
            statDeliveredToB++;
            bReceived[bRecvBase] = false;
            bPayloadBuf[bRecvBase] = null;
            bRecvBase = (bRecvBase + 1) % LimitSeqNo;
        }

        // send cumulative ACK for last in-order delivered with SACK list
        sendBAck((bRecvBase + LimitSeqNo - 1) % LimitSeqNo, buildSackArray());
    }
    
    // This routine will be called once, before any of your other B-side 
    // routines are called. It can be used to do any required
    // initialization (e.g. of member variables you add to control the state
    // of entity B).
    protected void bInit()
    {
        // Receiver state already initialized in aInit()
    }

    // Use to print final statistics
    protected void Simulation_done()
    {
		// TO PRINT THE STATISTICS, FILL IN THE DETAILS BY PUTTING VARIBALE NAMES. DO NOT CHANGE THE FORMAT OF PRINTED OUTPUT
        System.out.println("\n\n===============STATISTICS=======================");
        System.out.println("Number of original packets transmitted by A:" + statOriginalByA);
        System.out.println("Number of retransmissions by A:" + statRetransByA);
        System.out.println("Number of data packets delivered to layer 5 at B:" + statDeliveredToB);
        System.out.println("Number of ACK packets sent by B:" + statAckByB);
        System.out.println("Number of corrupted packets:" + statCorruptedArrivals);
        // Ratios per PA2 handout formulas
        double totalSent = (double)(statOriginalByA + statRetransByA + statAckByB);
        double lostRatio = totalSent > 0 ? ((double)(statRetransByA - statCorruptedArrivals)) / totalSent : 0.0;
        // denominator for corruption ratio excludes estimated lost packets
        double denomCorr = totalSent - (statRetransByA - statCorruptedArrivals);
        double corruptRatio = denomCorr > 0 ? ((double)statCorruptedArrivals) / denomCorr : 0.0;
        System.out.println("Ratio of lost packets:" + lostRatio );
        System.out.println("Ratio of corrupted packets:" + corruptRatio);
        double avgRtt = statRttCount > 0 ? (statRttSum / statRttCount) : 0.0;
        double avgComm = statCommCount > 0 ? (statCommSum / statCommCount) : 0.0;
        System.out.println("Average RTT:" + avgRtt);
        System.out.println("Average communication time:" + avgComm);
        System.out.println("==================================================");

        // PRINT YOUR OWN STATISTIC HERE TO CHECK THE CORRECTNESS OF YOUR PROGRAM
        System.out.println("\nEXTRA:");
        // EXAMPLE GIVEN BELOW
        //System.out.println("Example statistic you want to check e.g. number of ACK packets received by A :" + "<YourVariableHere>"); 
        // Throughput/Goodput (units: bytes per simulation time unit)
        double finalTime = getTime();
        int payloadSize = MAXDATASIZE;           // bytes of application payload per data packet
        int packetSize = MAXDATASIZE;            // bytes per data packet (adjust if counting headers)
        double throughput = finalTime > 0 ? ((statOriginalByA + statRetransByA) * (double)packetSize) / finalTime : 0.0;
        double goodput = finalTime > 0 ? (statOriginalByA * (double)payloadSize) / finalTime : 0.0;
        System.out.println("Throughput:" + throughput);
        System.out.println("Goodput:" + goodput);
        double avgPacketDelay = statPktDelayCount > 0 ? (statPktDelaySum / statPktDelayCount) : 0.0;
        System.out.println("Average packet delay:" + avgPacketDelay);
        
    }	

    // ===== Helper methods =====
    private int calcChecksum(int seq, int ack, String payload) {
        int sum = 0;
        if (payload != null) {
            for (int i = 0; i < payload.length(); i++) sum += (int)payload.charAt(i);
        }
        sum += seq;
        sum += ack;
        return sum;
    }

    private boolean isCorrupt(Packet p) {
        String pl = p.getPayload();
        if (pl == null) pl = "";
        int cs = calcChecksum(p.getSeqnum(), p.getAcknum(), pl);
        return cs != p.getChecksum();
    }

    private int modInc(int x) {
        return (x + 1) % LimitSeqNo;
    }

    private int modIncBy(int x, int by) {
        return (x + by) % LimitSeqNo;
    }

    private int distance(int start, int end) {
        // number of steps from start to reach end in modulo space
        return (end - start + LimitSeqNo) % LimitSeqNo;
    }

    private boolean inWindow(int seq, int base, int win) {
        int d = (seq - base + LimitSeqNo) % LimitSeqNo;
        return d < win;
    }

    private int outstandingCount() {
        return distance(aBase, aNextSeq);
    }

    private boolean hasWindowSpace() {
        return outstandingCount() < WindowSize;
    }

    private void startATimer() {
        if (!aTimerActive) {
            startTimer(A, RxmtInterval);
            aTimerActive = true;
        }
    }

    private void stopATimer() {
        if (aTimerActive) {
            stopTimer(A);
            aTimerActive = false;
        }
    }

    private void restartATimer() {
        // For reproducing trace: always show stop/start regardless of current state
        stopTimer(A);
        startTimer(A, RxmtInterval);
        aTimerActive = true;
    }

    private void sendNewDataFromMessage(String data) {
        int seq = aNextSeq;
        String payload = data == null ? "" : data;
        int checksum = calcChecksum(seq, -1, payload);
        Packet pkt = new Packet(seq, -1, checksum, payload);

        aWindowPkts[seq] = new Packet(pkt);
        aInUse[seq] = true;
        aAcked[seq] = false;
        aRetransmitted[seq] = false;
        aFirstSendTime[seq] = getTime();
        aCommCounted[seq] = false; // reset comm-time counted flag for this seq (wrap-around safe)
        aSacked[seq] = false;
        // comm time will be counted when ACKed first time

        toLayer3(A, pkt);
        statOriginalByA++;
        // For reproducing trace behavior: unconditionally stop+start timer on every send
        stopTimer(A);
        startTimer(A, RxmtInterval);
        aTimerActive = true;

        aNextSeq = (aNextSeq + 1) % LimitSeqNo;
    }

    private void fillWindowFromQueue() {
        while (hasWindowSpace() && !aMsgQueue.isEmpty()) {
            Message m = aMsgQueue.poll();
            if (m != null) {
                sendNewDataFromMessage(m.getData());
            }
        }
    }

    private void sendBAck(int acknum) { sendBAck(acknum, null); }

    private void sendBAck(int acknum, int[] sackList) {
        int checksum = calcChecksum(-1, acknum, "");
        Packet ackPkt = new Packet(-1, acknum, checksum);
        if (sackList != null) ackPkt.setSack(sackList);
        // Print B's ACK with SACK sequence
        StringBuilder sb = new StringBuilder();
        sb.append("B sending ACK ").append(acknum).append(" SACK: ");
        if (sackList == null || sackList.length == 0) {
            sb.append("[]");
        } else {
            sb.append("[");
            for (int i = 0; i < sackList.length; i++) {
                if (i > 0) sb.append(", ");
                sb.append(sackList[i]);
            }
            sb.append("]");
        }
        System.out.println(sb.toString());
        toLayer3(B, ackPkt);
        statAckByB++;
    }

    private void pruneSackOrder() {
        // Remove entries that are no longer out-of-order or have been delivered
        Iterator<Integer> it = bSackOrder.iterator();
        while (it.hasNext()) {
            int s = it.next();
            if (!bReceived[s]) { it.remove(); continue; }
            if (!inWindow(s, bRecvBase, WindowSize) || s == bRecvBase) {
                it.remove();
            }
        }
    }

    private int[] buildSackArray() {
        pruneSackOrder();
        int n = Math.min(5, bSackOrder.size());
        if (n == 0) return null;
        int[] res = new int[n];
        int i = 0;
        for (Integer v : bSackOrder) {
            if (i >= n) break;
            res[i++] = v.intValue();
        }
        return res;
    }
}
