import socket
import threading
import time
import json
import hashlib
import random
import sys
import os

# config
PORTS = {1: 5001, 2: 5002, 3: 5003, 4: 5004, 5: 5005}
HOST = 'localhost'
DELAY = 3

class Block:
    def __init__(self, sender, receiver, amount, prev_hash, nonce=None, current_hash=None):
        self.sender = sender
        self.receiver = receiver
        self.amount = amount
        self.prev_hash = prev_hash
        self.nonce = nonce
        self.hash = current_hash

    def to_dict(self):
        return {
            "sender": self.sender, "receiver": self.receiver, "amount": self.amount,
            "prev_hash": self.prev_hash, "nonce": self.nonce, "hash": self.hash
        }

    @staticmethod
    def from_dict(data):
        return Block(data['sender'], data['receiver'], data['amount'], 
                     data['prev_hash'], data['nonce'], data['hash'])

    def calculate_hash_input(self, nonce):
        txn_string = f"{self.sender},{self.receiver},{self.amount}"
        return f"{txn_string}{nonce}{self.prev_hash}"

class BlockchainNode:
    def __init__(self, node_id):
        self.node_id = node_id
        self.blockchain = []
        self.balances = {1: 100, 2: 100, 3: 100, 4: 100, 5: 100}
        self.filename = f"state_{node_id}.json"
        
        # paxos state
        self.ballot_num = [0, node_id, 0]
        self.accept_num = [0, 0, 0]
        self.accept_val = None
        self.pending_txn = None
        
        # leader state
        self.promises = []
        self.accepted_counts = 0
        self.is_leader = False
        
        # networking
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((HOST, PORTS[node_id]))
        self.running = True
        self.paused = False

        self.recover_state()

    # --- network/utils ---
    
    # simulates network delay and sends message to specified port
    def send_msg(self, target_id, msg):
        def delayed_send():
            if self.paused: return 
            time.sleep(DELAY)
            try:
                data = json.dumps(msg).encode('utf-8')
                self.sock.sendto(data, (HOST, PORTS[target_id]))
            except Exception as e:
                print(f"Error sending to {target_id}: {e}")
        threading.Thread(target=delayed_send).start()

    def broadcast(self, msg):
        for pid in PORTS:
            self.send_msg(pid, msg)

    def log(self, message):
        print(f"[Node {self.node_id}] {message}")

    # --- blockchain ---

    def get_last_hash(self):
        if not self.blockchain:
            return "0" * 64
        return self.blockchain[-1].hash

    def perform_pow(self, block):
        self.log("Mining PoW")
        while True:
            nonce = ''.join(random.choices('abcdefghijklmnopqrstuvwxyz0123456789', k=8))
            inp = block.calculate_hash_input(nonce)
            h = hashlib.sha256(inp.encode()).hexdigest()
            if h[-1] in ['0', '1', '2', '3', '4']:
                block.nonce = nonce
                block.hash = h
                self.log(f"PoW found. Nonce: {nonce}, Hash: {h}")
                return
            if not self.running: return

    def update_balance(self, sender, receiver, amount):
        self.balances[sender] -= amount
        self.balances[receiver] += amount

    def persist_state(self, block=None, status="tentative"):
        state = {
            "blockchain": [b.to_dict() for b in self.blockchain],
            "balances": self.balances,
            "ballot_num": self.ballot_num
        }
        with open(self.filename, 'w') as f:
            json.dump(state, f)

    def recover_state(self):
        if os.path.exists(self.filename):
            with open(self.filename, 'r') as f:
                data = json.load(f)
                self.blockchain = [Block.from_dict(b) for b in data["blockchain"]]
                self.balances = {int(k): v for k,v in data["balances"].items()}
                saved_ballot = data.get("ballot_num", [0, self.node_id, 0])
                self.ballot_num = [saved_ballot[0], self.node_id, len(self.blockchain)]
            self.log("state recovered from disk")

    # --- paxos ---

    # prepare phase
    def start_paxos(self, receiver, amount):
        if self.balances[self.node_id] < amount:
            print("Insufficient funds.")
            return

        depth = len(self.blockchain)
        self.ballot_num = [self.ballot_num[0] + 1, self.node_id, depth]
        
        self.promises = []
        self.is_leader = True
        self.current_txn = (self.node_id, receiver, amount)
        self.pending_txn = self.current_txn
        
        msg = {
            "type": "PREPARE",
            "sender_id": self.node_id,
            "ballot": self.ballot_num,
            "depth": depth
        }
        self.log(f"starting leader election for depth {depth}. Sending PREPARE {self.ballot_num}")
        self.broadcast(msg)

    def handle_message(self, msg_data):
        msg = json.loads(msg_data)
        m_type = msg["type"]
        sender_id = msg.get("sender_id")
        
        m_ballot = msg.get("ballot")
        current_depth = len(self.blockchain)
        
        remote_depth = -1
        if "ballot" in msg:
            remote_depth = msg["ballot"][2]
        elif "depth" in msg:
            remote_depth = msg["depth"]
        elif "blockchain_len" in msg:
             remote_depth = msg["blockchain_len"]
             
        # if behind, request sync and ignore current Paxos message
        if remote_depth > len(self.blockchain):
            self.log(f"detected staleness. Local depth: {len(self.blockchain)}, Remote: {remote_depth}. Requesting sync..")
            self.request_sync(sender_id)
            return

        if m_type == "SYNC_REQ":
            self.handle_sync_req(msg["from_idx"], sender_id)
            return
        elif m_type == "SYNC_RESP":
            self.handle_sync_resp(msg["blocks"])
            return
        
        # acceptor logic
        if m_type == "PREPARE":
            if m_ballot[2] < current_depth:
                self.log(f"received stale PREPARE {m_ballot}. My depth: {current_depth}. NACKing")
                nack = {
                    "type": "NACK",
                    "sender_id": self.node_id,
                    "blockchain_len": current_depth
                }
                self.send_msg(msg["sender_id"], nack)
                return
            
            # check prepare
            if m_ballot >= self.ballot_num:
                self.ballot_num = m_ballot
                reply = {
                    "type": "PROMISE",
                    "sender_id": self.node_id, 
                    "ballot": self.ballot_num,
                    "accept_num": self.accept_num,
                    "accept_val": self.accept_val 
                }
                self.send_msg(m_ballot[1], reply)
            else:
                self.log(f"received PREPARE {m_ballot}. Rejected: already promised {self.ballot_num}.")

        elif m_type == "ACCEPT":
            if m_ballot >= self.ballot_num:
                self.ballot_num = m_ballot
                self.accept_num = m_ballot
                self.accept_val = msg["block"]
                
                reply = {
                    "type": "ACCEPTED",
                    "ballot": self.ballot_num,
                    "block": self.accept_val
                }
                self.send_msg(m_ballot[1], reply)

        elif m_type == "DECIDE":
            block_data = msg["block"]
            new_block = Block.from_dict(block_data)
            
            if len(self.blockchain) > 0 and self.blockchain[-1].hash == new_block.hash:
                return 

            self.blockchain.append(new_block)
            self.update_balance(new_block.sender, new_block.receiver, new_block.amount)
            self.persist_state(status="decided")
            self.log(f"Block Committed. Depth: {len(self.blockchain)}. Balance Updated.")
            
            self.ballot_num = [0, self.node_id, len(self.blockchain)]
            self.accept_num = [0, 0, 0]
            self.accept_val = None


        # leader logic
        elif m_type == "PROMISE":
            if not self.is_leader: return

            if msg["ballot"] == self.ballot_num:
                self.promises.append(msg)
                
                if len(self.promises) == 3:
                    self.log("leader has received majority")

                    sender, receiver, amount = self.current_txn
                    prev_hash = self.get_last_hash()
                    
                    new_block = Block(sender, receiver, amount, prev_hash)
                    self.perform_pow(new_block)
                    
                    accept_msg = {
                        "type": "ACCEPT",
                        "ballot": self.ballot_num,
                        "block": new_block.to_dict()
                    }
                    self.broadcast(accept_msg)
                    self.accepted_counts = 0 
                    
        elif m_type == "NACK":
            if sender_id is not None:
                self.request_sync(sender_id)

            if self.is_leader:
                self.log("received NACK as leader, aborting current round.")
                self.is_leader = False
                self.promises = []
                self.accepted_counts = 0
            return

        elif m_type == "ACCEPTED":
            if not self.is_leader: return
            if msg["ballot"] == self.ballot_num:
                self.accepted_counts += 1
                if self.accepted_counts == 3:
                    self.log("majority Accepted. Deciding..")
                    decide_msg = {
                                "type": "DECIDE",
                                "sender_id": self.node_id,
                                "block": msg["block"],
                            }
                    self.broadcast(decide_msg)

    def request_sync(self, target_id):
        msg = {
            "type": "SYNC_REQ",
            "sender_id": self.node_id,
            "from_idx": len(self.blockchain) 
        }
        self.send_msg(target_id, msg)

    def handle_sync_req(self, from_idx, target_id):
        if from_idx >= len(self.blockchain):
            return

        missing_blocks = [b.to_dict() for b in self.blockchain[from_idx:]]
        
        msg = {
            "type": "SYNC_RESP",
            "sender_id": self.node_id,
            "blocks": missing_blocks
        }
        self.send_msg(target_id, msg)

    def handle_sync_resp(self, new_blocks_data):
        self.log(f"received {len(new_blocks_data)} blocks from sync")
        
        for b_data in new_blocks_data:
            block = Block.from_dict(b_data)
            
            last_hash = self.get_last_hash()
            if block.prev_hash != last_hash:
                self.log("Sync Error: Hash chain mismatch. Discarding.")
                return 
            
            self.blockchain.append(block)
            self.update_balance(block.sender, block.receiver, block.amount)
            
        self.persist_state(status="decided")
        self.log(f"Sync Complete. New Depth: {len(self.blockchain)}")

        if self.pending_txn is not None and not self.is_leader:
            sender, receiver, amount = self.pending_txn
            # only retry if we still have enough balance
            if self.balances[self.node_id] >= amount:
                self.log("Retrying pending transaction after sync.")
                self.start_paxos(receiver, amount)
        
    # --- cli ---
    
    def listen(self):
        while self.running:
            if self.paused: 
                time.sleep(1)
                continue
            try:
                data, addr = self.sock.recvfrom(4096)
                threading.Thread(target=self.handle_message, args=(data.decode(),)).start()
            except:
                pass

    def run_ui(self):
        print(f"node {self.node_id} started")
        threading.Thread(target=self.listen).start()
        
        while True:
            try:
                cmd = input(f"Node-{self.node_id}>> ").strip().split()
                if not cmd: continue
                
                if cmd[0] == "moneyTransfer":
                    # usage: moneyTransfer dest_id amount
                    if len(cmd) < 3: 
                        print("Usage: moneyTransfer <dest_id> <amount>")
                        continue
                    dest = int(cmd[1])
                    amt = float(cmd[2])
                    self.start_paxos(dest, amt)
                    
                elif cmd[0] == "failProcess":
                    self.paused = True
                    print("Process Failed (Paused).")
                    
                elif cmd[0] == "fixProcess": 
                    self.paused = False
                    self.recover_state()
                    print("Process Restarted.")
                    
                elif cmd[0] == "printBlockchain": 
                    for b in self.blockchain:
                        print(f"{b.to_dict()}")
                        
                elif cmd[0] == "printBalance":
                    print(f"[Node {self.node_id}] BALANCE {json.dumps(self.balances, sort_keys=True)}")
                    
            except Exception as e:
                print(f"Error: {e}")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("ERROR python node.py <node_id (1-5)>")
        sys.exit(1)
        
    node_id = int(sys.argv[1])
    node = BlockchainNode(node_id)
    node.run_ui()