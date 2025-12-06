import socket
import threading
import time
import json
import hashlib
import random
import sys
import os

# --- Configuration & Constants ---
# Hardcoded configuration for the 5 processes as per [cite: 100]
PORTS = {1: 5001, 2: 5002, 3: 5003, 4: 5004, 5: 5005}
HOST = 'localhost'
DELAY = 3  # Seconds of network delay [cite: 102]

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
        # Format: Txns || Nonce || PrevHash [cite: 31]
        txn_string = f"{self.sender},{self.receiver},{self.amount}"
        return f"{txn_string}{nonce}{self.prev_hash}"

class BlockchainNode:
    def __init__(self, node_id):
        self.node_id = node_id
        self.blockchain = [] # List of committed blocks [cite: 19]
        self.balances = {1: 100, 2: 100, 3: 100, 4: 100, 5: 100} # Initial balance [cite: 22]
        self.filename = f"state_{node_id}.json"
        
        # Paxos State (volatile + persistent)
        self.ballot_num = [0, node_id, 0] # <seq_num, proc_id, depth> 
        self.accept_num = [0, 0, 0]
        self.accept_val = None
        self.pending_txn = None
        
        # Leader State (volatile)
        self.promises = []
        self.accepted_counts = 0
        self.is_leader = False
        
        # Networking
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((HOST, PORTS[node_id]))
        self.running = True
        self.paused = False

        # Load state if exists (Crash Recovery) [cite: 93]
        self.recover_state()

    # --- 1. Networking & Utilities ---
    
    def send_msg(self, target_id, msg):
        """Simulates network delay and sends JSON message."""
        def delayed_send():
            if self.paused: return 
            time.sleep(DELAY) # [cite: 102]
            try:
                data = json.dumps(msg).encode('utf-8')
                # In a real scenario, we might use TCP, but UDP is simpler for this structure
                # We assume direct connection logic here.
                self.sock.sendto(data, (HOST, PORTS[target_id]))
            except Exception as e:
                print(f"Error sending to {target_id}: {e}")
        
        threading.Thread(target=delayed_send).start()

    def broadcast(self, msg):
        for pid in PORTS:
            self.send_msg(pid, msg)

    def log(self, message):
        print(f"[Node {self.node_id}] {message}")

    # --- 2. Blockchain Logic ---

    def get_last_hash(self):
        if not self.blockchain:
            return "0" * 64 # Genesis prev_hash
        return self.blockchain[-1].hash

    def perform_pow(self, block):
        """Finds a nonce such that hash ends in 0-4 """
        self.log("Mining Proof of Work...")
        while True:
            nonce = ''.join(random.choices('abcdefghijklmnopqrstuvwxyz0123456789', k=8))
            inp = block.calculate_hash_input(nonce)
            h = hashlib.sha256(inp.encode()).hexdigest()
            # Check last character is digit 0-4 [cite: 42]
            if h[-1] in ['0', '1', '2', '3', '4']:
                block.nonce = nonce
                block.hash = h
                self.log(f"PoW Found! Nonce: {nonce}, Hash: {h}") # [cite: 106]
                return
            if not self.running: return

    def update_balance(self, sender, receiver, amount):
        # Update local table [cite: 60]
        self.balances[sender] -= amount
        self.balances[receiver] += amount

    # --- 3. Persistence ---

    def persist_state(self, block=None, status="tentative"):
        """Writes blockchain/table to disk. [cite: 81]"""
        state = {
            "blockchain": [b.to_dict() for b in self.blockchain],
            "balances": self.balances,
            "ballot_num": self.ballot_num
            # If we had a tentative block, we'd save it here too
        }
        with open(self.filename, 'w') as f:
            json.dump(state, f)

    def recover_state(self):
        if os.path.exists(self.filename):
            with open(self.filename, 'r') as f:
                data = json.load(f)
                self.blockchain = [Block.from_dict(b) for b in data["blockchain"]]
                self.balances = {int(k): v for k,v in data["balances"].items()}
                # Ballot recovery: Reset volatile Paxos state for new round
                # but keep depth consistent
                saved_ballot = data.get("ballot_num", [0, self.node_id, 0])
                self.ballot_num = [saved_ballot[0], self.node_id, len(self.blockchain)]
            self.log("State recovered from disk.")

    # --- 4. Paxos Implementation ---

    def start_paxos(self, receiver, amount):
        """Phase 1: Prepare"""
        # Check balance [cite: 90]
        if self.balances[self.node_id] < amount:
            print("Insufficient funds.")
            return

        depth = len(self.blockchain)
        # Increment sequence number for new attempt
        self.ballot_num = [self.ballot_num[0] + 1, self.node_id, depth]
        
        self.promises = []
        self.is_leader = True
        self.current_txn = (self.node_id, receiver, amount) # Store proposed txn
        self.pending_txn = self.current_txn
        
        msg = {
            "type": "PREPARE",
            "sender_id": self.node_id, # ADD THIS
            "ballot": self.ballot_num,
            "depth": depth # Explicitly sending depth helps
        }
        self.log(f"Starting Leader Election for depth {depth}. Sending PREPARE {self.ballot_num}")
        self.broadcast(msg)

    def handle_message(self, msg_data):
        msg = json.loads(msg_data)
        m_type = msg["type"]
        sender_id = msg.get("sender_id")
        
        # Ballot unpacking: <seq, pid, depth>
        m_ballot = msg.get("ballot")
        
        current_depth = len(self.blockchain)
        
        # 1. Check if the incoming message implies a longer blockchain
        # We look for specific keys that indicate depth
        remote_depth = -1
        if "ballot" in msg:
            remote_depth = msg["ballot"][2] # <seq, pid, depth>
        elif "depth" in msg:
            remote_depth = msg["depth"]
        elif "blockchain_len" in msg:
             remote_depth = msg["blockchain_len"]
             
        # If we are behind, request a sync and IGNORE the current Paxos message
        if remote_depth > len(self.blockchain):
            self.log(f"Detected staleness. My depth: {len(self.blockchain)}, Remote: {remote_depth}. Requesting Sync...")
            self.request_sync(sender_id)
            return

        # 2. Handle Sync Messages
        if m_type == "SYNC_REQ":
            self.handle_sync_req(msg["from_idx"], sender_id)
            return
        elif m_type == "SYNC_RESP":
            self.handle_sync_resp(msg["blocks"])
            return
        
        # --- ACCEPTOR LOGIC ---
        if m_type == "PREPARE":
            # 1. Check for stale depth (if proposer is behind)
            if m_ballot[2] < current_depth:
                self.log(f"Received stale PREPARE {m_ballot}. My depth: {current_depth}. NACKing.")
                # Reject with NACK and provide current depth for sync
                nack = {
                    "type": "NACK",
                    "sender_id": self.node_id,
                    "blockchain_len": current_depth
                }
                self.send_msg(msg["sender_id"], nack)
                return
            
            # Standard Paxos Prepare Check
            # If msg ballot > my promised ballot
            if m_ballot >= self.ballot_num:
                self.ballot_num = m_ballot
                # Send Promise
                reply = {
                    "type": "PROMISE",
                    "sender_id": self.node_id, # Ensure sender_id is here too
                    "ballot": self.ballot_num,
                    "accept_num": self.accept_num,
                    "accept_val": self.accept_val # Send back any previously accepted val
                }
                self.send_msg(m_ballot[1], reply)
            else:
                self.log(f"Received PREPARE {m_ballot}. Rejected: already promised {self.ballot_num}.")
                # Standard rejection (implicitly NACK by sending PROMISE for higher ballot)

        elif m_type == "ACCEPT":
            # [cite: 58]
            if m_ballot >= self.ballot_num:
                self.ballot_num = m_ballot
                self.accept_num = m_ballot
                self.accept_val = msg["block"]
                
                # Write tentative to disk (Simulated by generic persist here) [cite: 83]
                # In full implementation, mark this specific block as tentative in a separate file or log
                
                reply = {
                    "type": "ACCEPTED",
                    "ballot": self.ballot_num,
                    "block": self.accept_val
                }
                # Reply to Leader (and usually learners, but here leader drives decision)
                self.send_msg(m_ballot[1], reply)

        elif m_type == "DECIDE":
            # [cite: 60, 84]
            block_data = msg["block"]
            new_block = Block.from_dict(block_data)
            
            # Idempotency check
            if len(self.blockchain) > 0 and self.blockchain[-1].hash == new_block.hash:
                return 

            self.blockchain.append(new_block)
            self.update_balance(new_block.sender, new_block.receiver, new_block.amount)
            self.persist_state(status="decided")
            self.log(f"Block Committed. Depth: {len(self.blockchain)}. Balance Updated.")
            
            # Reset Paxos state for next depth [cite: 66, 67]
            self.ballot_num = [0, self.node_id, len(self.blockchain)]
            self.accept_num = [0, 0, 0]
            self.accept_val = None


        # --- LEADER LOGIC ---
        elif m_type == "PROMISE":
            if not self.is_leader: return
            # Verify this promise is for my current round
            if msg["ballot"] == self.ballot_num:
                self.promises.append(msg)
                
                # Check Majority (3 out of 5)
                if len(self.promises) == 3:
                    self.log("Majority Promises received.")
                    # If any acceptor had a value, adopt the one with highest accept_num
                    # (Simplified here: assuming we propose our own new txn if no conflict)
                    
                    # Create Block
                    sender, receiver, amount = self.current_txn
                    prev_hash = self.get_last_hash()
                    
                    new_block = Block(sender, receiver, amount, prev_hash)
                    
                    # Compute Nonce (Heavy operation) [cite: 56]
                    self.perform_pow(new_block)
                    
                    # Send Accept
                    accept_msg = {
                        "type": "ACCEPT",
                        "ballot": self.ballot_num,
                        "block": new_block.to_dict()
                    }
                    self.broadcast(accept_msg)
                    self.accepted_counts = 0 # Reset for next phase
                    
        elif m_type == "NACK":
            # Someone says they're ahead of us
            # 1) Try to sync to their chain
            if sender_id is not None:
                self.request_sync(sender_id)

            # 2) Give up this leadership attempt
            if self.is_leader:
                self.log("Received NACK as leader; aborting current round.")
                self.is_leader = False
                self.promises = []
                self.accepted_counts = 0
            return

        elif m_type == "ACCEPTED":
            if not self.is_leader: return
            if msg["ballot"] == self.ballot_num:
                self.accepted_counts += 1
                if self.accepted_counts == 3: # Majority
                    self.log("Majority Accepted. Deciding...")
                    decide_msg = {
                                "type": "DECIDE",
                                "sender_id": self.node_id, # ADD THIS
                                "block": msg["block"],
                            }
                    self.broadcast(decide_msg) # Includes self
    def request_sync(self, target_id):
        """Sends a request to a peer to get missing blocks."""
        msg = {
            "type": "SYNC_REQ",
            "sender_id": self.node_id,
            "from_idx": len(self.blockchain) # I need blocks starting from here
        }
        self.send_msg(target_id, msg)

    def handle_sync_req(self, from_idx, target_id):
        """Standard Node: Sends blocks to the lagging node."""
        if from_idx >= len(self.blockchain):
            return # They are actually up to date

        # Get the slice of missing blocks
        missing_blocks = [b.to_dict() for b in self.blockchain[from_idx:]]
        
        msg = {
            "type": "SYNC_RESP",
            "sender_id": self.node_id,
            "blocks": missing_blocks
        }
        self.send_msg(target_id, msg)

    def handle_sync_resp(self, new_blocks_data):
        """Lagging Node: Processes received blocks and updates state."""
        self.log(f"Received {len(new_blocks_data)} blocks from sync.")
        
        for b_data in new_blocks_data:
            block = Block.from_dict(b_data)
            
            # Validation: Verify Hash Pointer
            last_hash = self.get_last_hash()
            if block.prev_hash != last_hash:
                self.log("Sync Error: Hash chain mismatch. Discarding.")
                return 
            
            # Append and Update State
            self.blockchain.append(block)
            self.update_balance(block.sender, block.receiver, block.amount)
            
        # Persist the fully updated chain to disk
        self.persist_state(status="decided")
        self.log(f"Sync Complete. New Depth: {len(self.blockchain)}")

        if self.pending_txn is not None and not self.is_leader:
            sender, receiver, amount = self.pending_txn
            # only retry if we still have enough balance
            if self.balances[self.node_id] >= amount:
                self.log("Retrying pending transaction after sync.")
                self.start_paxos(receiver, amount)
        
    # --- 5. Main Loop & CLI ---
    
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
        print(f"Node {self.node_id} Started.")
        threading.Thread(target=self.listen).start()
        
        while True:
            try:
                cmd = input(f"Node-{self.node_id}>> ").strip().split()
                if not cmd: continue
                
                if cmd[0] == "moneyTransfer": # [cite: 89]
                    # usage: moneyTransfer dest_id amount
                    if len(cmd) < 3: 
                        print("Usage: moneyTransfer <dest_id> <amount>")
                        continue
                    dest = int(cmd[1])
                    amt = float(cmd[2])
                    self.start_paxos(dest, amt)
                    
                elif cmd[0] == "failProcess": # [cite: 91]
                    self.paused = True
                    print("Process Failed (Paused).")
                    
                elif cmd[0] == "fixProcess": # [cite: 92]
                    self.paused = False
                    self.recover_state()
                    print("Process Restarted.")
                    
                elif cmd[0] == "printBlockchain": # [cite: 94]
                    for b in self.blockchain:
                        print(f"{b.to_dict()}")
                        
                elif cmd[0] == "printBalance": # [cite: 95]
                    print(f"[Node {self.node_id}] BALANCE {json.dumps(self.balances, sort_keys=True)}")
                    
            except Exception as e:
                print(f"Error: {e}")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python node.py <node_id (1-5)>")
        sys.exit(1)
        
    node_id = int(sys.argv[1])
    node = BlockchainNode(node_id)
    node.run_ui()