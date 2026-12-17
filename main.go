package main

import (
	"container/heap"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"go.nanomsg.org/mangos/v3"
	"go.nanomsg.org/mangos/v3/protocol/bus"

	_ "go.nanomsg.org/mangos/v3/transport/all"
)

// Priority Queue using Lamport total ordering:
// 1. Lowest Counter goes first
// 2. If Counters are equal, lowest NodeID breaks the tie
type ClockPQ []*Message

func (pq ClockPQ) Len() int { return len(pq) }

func (pq ClockPQ) Less(i, j int) bool {
	if pq[i].Clock.Counter == pq[j].Clock.Counter {
		return pq[i].Clock.NodeID < pq[j].Clock.NodeID
	}
	return pq[i].Clock.Counter < pq[j].Clock.Counter
}

func (pq ClockPQ) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}

func (pq *ClockPQ) Push(x any) {
	n := len(*pq)
	item := x.(*Message)
	item.index = n
	*pq = append(*pq, item)
}

func (pq *ClockPQ) Pop() any {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil  // don't stop the GC from reclaiming the item eventually
	item.index = -1 // for safety
	*pq = old[0 : n-1]
	return item
}

// Message defines a structured JSON payload for communication over the bus.
type Message struct {
	Clock    Clock  `json:"clock"`
	Type     string `json:"type"`
	Content  string `json:"content"`
	index    int    // The index of the item in the heap.
	ACKCount int
}

type Clock struct {
	Counter int
	NodeID  int
}

type MsgKey struct {
	NodeID  int
	Counter int
}

type Node struct {
	ID           int
	URL          string
	DataReplica  float64
	MessageQueue ClockPQ
	Clock        Clock
	MessageMap   map[MsgKey]*Message
	PendingACKs  map[MsgKey]int
}

const (
	MessageAddition       = "MSG_ADDITION"
	MessageMultiplication = "MSG_MULTIPLICATION"
	MessageACK            = "MSG_ACK"
)

var (
	startPort = 40890
	nodeCount = 2
	nodeState Node
)

// Send marshals a structured Message into JSON and sends it over the bus.
func Send(sock mangos.Socket, clock Clock, msgType string, content string) error {
	msg := Message{
		Clock:    clock,
		Type:     msgType,
		Content:  content,
		ACKCount: 1, // Count itself as an ACK
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return sock.Send(payload)
}

// parseMessage unmarshals incoming JSON bytes into a Message struct.
func parseMessage(data []byte) (Message, bool) {
	var msg Message
	if err := json.Unmarshal(data, &msg); err != nil {
		return Message{}, false
	}
	return msg, true
}

func die(format string, v ...any) {
	fmt.Fprintln(os.Stderr, fmt.Sprintf(format, v...))
	os.Exit(1)
}

func dataAddition(nodeState *Node, num float64) {
	nodeState.DataReplica += num
}

func dataMultiplication(nodeState *Node, num float64) {
	nodeState.DataReplica *= num
}

func drainReadyMessages(nodeState *Node) {
	for len(nodeState.MessageQueue) > 0 && nodeState.MessageQueue[0].ACKCount >= nodeCount {
		readyMsg := heap.Pop(&nodeState.MessageQueue).(*Message)
		delete(nodeState.MessageMap, MsgKey{NodeID: readyMsg.Clock.NodeID, Counter: readyMsg.Clock.Counter})
		data, err := strconv.ParseFloat(readyMsg.Content, 64)
		if err != nil {
			fmt.Printf("Node %d failed to parse content: %s\n", nodeState.ID, readyMsg.Content)
			continue
		}
		if readyMsg.Type == MessageAddition {
			dataAddition(nodeState, data)
			fmt.Printf("Node %d applied addition message: %s. New dataReplica: %f\n", nodeState.ID, readyMsg.Content, nodeState.DataReplica)
		} else if readyMsg.Type == MessageMultiplication {
			dataMultiplication(nodeState, data)
			fmt.Printf("Node %d applied multiplication message: %s. New dataReplica: %f\n", nodeState.ID, readyMsg.Content, nodeState.DataReplica)
		}
	}
}

func node(args []string) {
	var sock mangos.Socket
	var err error
	var rawMsg []byte

	if len(os.Args) < 2 || len(os.Args) > 3 {
		die("Usage: main <NODENAME> [INITIAL_CLOCK_COUNTER]")
	}

	nodeState.DataReplica = 1000.0

	id, err := strconv.Atoi(args[1])
	if err != nil {
		die("Invalid node ID: %s", args[1])
	}
	nodeState.ID = id

	nodeState.URL = fmt.Sprintf("tcp://127.0.0.1:%d", startPort+nodeState.ID)
	nodeState.MessageQueue = make(ClockPQ, 0)
	heap.Init(&nodeState.MessageQueue)
	nodeState.MessageMap = make(map[MsgKey]*Message)
	nodeState.PendingACKs = make(map[MsgKey]int)

	nodeState.Clock = Clock{Counter: 0, NodeID: nodeState.ID}
	if len(args) == 3 {
		nodeState.Clock.Counter, err = strconv.Atoi(args[2])
		if err != nil {
			die("Invalid initial clock counter: %s", args[2])
		}
	} else {
		nodeState.Clock.Counter = 0
	}

	if sock, err = bus.NewSocket(); err != nil {
		die("bus.NewSocket: %s", err)
	}
	port := startPort + nodeState.ID
	for {
		nodeState.URL = fmt.Sprintf("tcp://127.0.0.1:%d", port)
		if err = sock.Listen(nodeState.URL); err != nil {
			if strings.Contains(err.Error(), "address already in use") || strings.Contains(err.Error(), "Only one usage of each socket address") {
				port++
				continue
			}
			die("sock.Listen: %s", err.Error())
		}
		break
	}

	time.Sleep(1 * time.Second) // Wait for all nodes to start listening before dialing.
	for x := range nodeCount {
		if x <= nodeState.ID { // Only dial nodes with a higher ID, lower ID nodes will dial this node.
			continue
		}
		destURL := fmt.Sprintf("tcp://127.0.0.1:%d", startPort+x)
		if err = sock.Dial(destURL); err != nil {
			die("socket.Dial: %s", err.Error())
		}
	}

	time.Sleep(1 * time.Second) // Wait for all nodes to establish connections before sending messages.

	if nodeState.ID == 0 {
		addition := 100.0
		nodeState.Clock.Counter++
		msg := &Message{
			Clock:    nodeState.Clock,
			Type:     MessageAddition,
			Content:  fmt.Sprintf("%f", addition),
			ACKCount: 1, // Count itself as an ACK
		}
		heap.Push(&nodeState.MessageQueue, msg)
		nodeState.MessageMap[MsgKey{NodeID: msg.Clock.NodeID, Counter: msg.Clock.Counter}] = msg
		err = Send(sock, nodeState.Clock, msg.Type, msg.Content)
		if err != nil {
			die("Send: %s", err.Error())
		}
		fmt.Printf("Node %d sent addition message: %f\n", nodeState.ID, addition)
	}

	if nodeState.ID == 1 {
		multiplication := 1.01
		nodeState.Clock.Counter++
		msg := &Message{
			Clock:    nodeState.Clock,
			Type:     MessageMultiplication,
			Content:  fmt.Sprintf("%f", multiplication),
			ACKCount: 1, // Count itself as an ACK
		}
		heap.Push(&nodeState.MessageQueue, msg)
		nodeState.MessageMap[MsgKey{NodeID: msg.Clock.NodeID, Counter: msg.Clock.Counter}] = msg
		err = Send(sock, nodeState.Clock, msg.Type, msg.Content)
		if err != nil {
			die("Send: %s", err.Error())
		}
		fmt.Printf("Node %d sent multiplication message: %f\n", nodeState.ID, multiplication)
	}

	for {
		if rawMsg, err = sock.Recv(); err != nil {
			die("sock.Recv: %s", err.Error())
		}

		msg, isValid := parseMessage(rawMsg)
		if !isValid {
			continue
		}

		switch msg.Type {
		case MessageAddition:
			key := MsgKey{NodeID: msg.Clock.NodeID, Counter: msg.Clock.Counter}
			if _, exists := nodeState.MessageMap[key]; exists {
				continue
			}

			nodeState.Clock.Counter = max(nodeState.Clock.Counter, msg.Clock.Counter) + 1
			msg.ACKCount++ // ACK the message
			if earlyACKs, exists := nodeState.PendingACKs[key]; exists {
				msg.ACKCount += earlyACKs
				delete(nodeState.PendingACKs, key)
			}
			heap.Push(&nodeState.MessageQueue, &msg)
			nodeState.MessageMap[key] = &msg
			fmt.Printf("Node %d received addition message: %s from Node %d with Clock Counter %d\n", nodeState.ID, msg.Content, msg.Clock.NodeID, msg.Clock.Counter)

			nodeState.Clock.Counter++
			err = Send(sock, nodeState.Clock, MessageACK, fmt.Sprintf("%d, %d", msg.Clock.NodeID, msg.Clock.Counter))
			if err != nil {
				die("Send: %s", err.Error())
			}
			drainReadyMessages(&nodeState)

		case MessageMultiplication:
			key := MsgKey{NodeID: msg.Clock.NodeID, Counter: msg.Clock.Counter}
			if _, exists := nodeState.MessageMap[key]; exists {
				continue
			}

			nodeState.Clock.Counter = max(nodeState.Clock.Counter, msg.Clock.Counter) + 1
			msg.ACKCount++ // ACK the message
			if earlyACKs, exists := nodeState.PendingACKs[key]; exists {
				msg.ACKCount += earlyACKs
				delete(nodeState.PendingACKs, key)
			}
			heap.Push(&nodeState.MessageQueue, &msg)
			nodeState.MessageMap[key] = &msg
			fmt.Printf("Node %d received multiplication message: %s from Node %d with Clock Counter %d\n", nodeState.ID, msg.Content, msg.Clock.NodeID, msg.Clock.Counter)

			nodeState.Clock.Counter++
			err = Send(sock, nodeState.Clock, MessageACK, fmt.Sprintf("%d, %d", msg.Clock.NodeID, msg.Clock.Counter))
			if err != nil {
				die("Send: %s", err.Error())
			}
			drainReadyMessages(&nodeState)

		case MessageACK:
			nodeState.Clock.Counter = max(nodeState.Clock.Counter, msg.Clock.Counter) + 1
			fmt.Printf("Node %d received ACK message: %s\n", nodeState.ID, msg.Content)

			var origNodeID, origCounter int
			if _, err := fmt.Sscanf(msg.Content, "%d, %d", &origNodeID, &origCounter); err != nil {
				continue
			}
			key := MsgKey{NodeID: origNodeID, Counter: origCounter}

			if originalMsg, exists := nodeState.MessageMap[key]; exists {
				originalMsg.ACKCount++
				drainReadyMessages(&nodeState)
			} else {
				nodeState.PendingACKs[key]++
			}

		default:
			fmt.Printf("Node %d received unknown message type: %s\n", nodeState.ID, msg.Type)
			continue
		}
	}
}

func main() {
	if len(os.Args) >= 2 && len(os.Args) <= 3 {
		node(os.Args)
		os.Exit(0)
	}
	fmt.Fprintf(os.Stderr, "Usage: main <NODENAME> [INITIAL_CLOCK_COUNTER] \n")
	os.Exit(1)
}
