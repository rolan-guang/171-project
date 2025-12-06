import subprocess
import time
import sys
import os
import select
import json

# Configuration
NODE_COUNT = 5
NODE_PORTS = {i: 5000 + i for i in range(1, NODE_COUNT + 1)}
NODE_PROCESSES = {}
NODE_STDOUT = {}  # Dictionary to store output for later analysis

# --- Core Functions ---

def start_nodes():
    """Starts all 5 nodes in separate subprocesses."""
    print("--- 0. CLEANING OLD STATE FILES ---")
    for i in range(1, NODE_COUNT + 1):
        fname = f"state_{i}.json"
        if os.path.exists(fname):
            os.remove(fname)
            print(f"  removed {fname}")
            
    print("--- 1. STARTING ALL 5 NODES ---")
    for i in range(1, NODE_COUNT + 1):
        # Run child Python in unbuffered mode (-u)
        process = subprocess.Popen(
            [sys.executable, "-u", "node.py", str(i)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1
        )
        NODE_PROCESSES[i] = process
        NODE_STDOUT[i] = []
        print(f"✅ Node {i} started (PID: {process.pid})")
    # Give nodes time to bind ports and initialize
    time.sleep(5)


def send_command(node_id, command):
    """Sends a CLI command to a specific running node."""
    proc = NODE_PROCESSES.get(node_id)
    if proc is None or proc.poll() is not None:
        print(f"⚠️ Warning: Node {node_id} is not running. Cannot send command: {command}")
        return
    
    proc.stdin.write(command + '\n')
    proc.stdin.flush()
    print(f"\n[SENT] Node {node_id} received: '{command}'")
    # Small pause to allow input processing
    time.sleep(0.1)


def wait_and_monitor(duration, message=""):
    """Waits for a duration while collecting output from all nodes."""
    print(f"\n--- MONITORING: {message} for {duration} seconds ---")
    end_time = time.time() + duration
    
    while time.time() < end_time:
        for i, proc in NODE_PROCESSES.items():
            if proc is None or proc.poll() is not None:
                continue

            # Non-blocking read: only read if there's data
            while True:
                rlist, _, _ = select.select([proc.stdout], [], [], 0)
                if not rlist:
                    break  # no data ready

                line = proc.stdout.readline()
                if not line:
                    break  # EOF or no more data

                # Only store/print relevant Paxos/Commit logs
                if line.startswith(f"[Node {i}]") or line.startswith("Node"):
                    print(f"  P{i}: {line.strip()}")
                    NODE_STDOUT[i].append(line.strip())
        time.sleep(0.1)

def get_latest_balance(node_id):
    """
    Parse the most recent BALANCE line for a node from NODE_STDOUT.
    Returns a dict {int: float} or None if none seen.
    """
    lines = NODE_STDOUT.get(node_id, [])
    balance_lines = [l for l in lines if "BALANCE" in l]
    if not balance_lines:
        return None
    
    last = balance_lines[-1]
    # Expected format: "[Node X] BALANCE {...json...}"
    try:
        prefix, json_part = last.split("BALANCE", 1)
        balances = json.loads(json_part.strip())
        # keys are strings in JSON; convert to int for nicer comparisons
        return {int(k): v for k, v in balances.items()}
    except Exception as e:
        print(f"Error parsing balance for node {node_id}: {e}")
        print(f"Line was: {last}")
        return None
    

def kill_node(node_id):
    """Simulates a hard crash (kill -9)."""
    proc = NODE_PROCESSES.get(node_id)
    if proc is not None and proc.poll() is None:
        proc.kill()
        print(f"🛑 Node {node_id} hard-killed.")
        NODE_PROCESSES[node_id] = None  # Mark as dead


def cleanup():
    """Terminates all running nodes."""
    print("\n--- CLEANUP: Terminating all processes ---")
    for i, proc in NODE_PROCESSES.items():
        if proc is not None and proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=1)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
    print("All nodes terminated.")


# --- Test Scenarios ---

def test_sequential():
    """Scenario 2: Sequential Transfers."""
    print("\n\n======== RUNNING TEST: SEQUENTIAL TRANSFERS ========")
    
    send_command(1, "moneyTransfer 2 10")  # P1 -> P2, 10
    wait_and_monitor(15, "Waiting for P1's block to commit")
    
    send_command(3, "moneyTransfer 4 5")   # P3 -> P4, 5
    wait_and_monitor(15, "Waiting for P3's block to commit")
    
    # Final verification
    send_command(1, "printBalance")
    wait_and_monitor(5, "Checking final balance after sequential transfers")
    
    balances = get_latest_balance(1)
    expected = {1: 90, 2: 110, 3: 95, 4: 105, 5: 100}
    print(f"sequential balances: {balances}")
    
    if balances != expected:
        print(f"[FAIL] Expected {expected}, got {balances}")
    else:
        print("[PASS] Sequential transfers balances are correct.")


def test_concurrent():
    """Scenario 3: Concurrent Transfers (Requires Retry Fix, if you add it)."""
    print("\n\n======== RUNNING TEST: CONCURRENT TRANSFERS ========")
    
    # 1. Start two proposals "simultaneously"
    send_command(2, "moneyTransfer 5 5")  # P2 -> P5, 5
    send_command(4, "moneyTransfer 1 5")  # P4 -> P1, 5
    
    # Allow enough time for both proposals (and any retry logic you add)
    wait_and_monitor(30, "Waiting for concurrent Paxos rounds to complete")
    
    # Final verification
    send_command(1, "printBalance")
    wait_and_monitor(5, "Checking final balance after concurrent transfers")
    
    balances = get_latest_balance(1)
    expected = {1: 95, 2: 110, 3: 95, 4: 100, 5: 100}
    print(f"concurrent balances: {balances}")
    
    if balances != expected:
        print(f"[FAIL] Expected {expected}, got {balances}")
    else:
        print("[PASS] Concurrent transfers balances are correct.")
        


def test_crash_recovery():
    """Scenario 4: Crash Failure and Recovery."""
    print("\n\n======== RUNNING TEST: CRASH AND RECOVERY ========")
    
    # 1. Simulate a process failure: pause P3 logic
    send_command(3, "failProcess")
    wait_and_monitor(5, "P3 failed (paused)")
    
    # 2. Commit two blocks while P3 is down
    send_command(1, "moneyTransfer 2 5")  # Block 1
    wait_and_monitor(15, "P1 commits Block 1")
    
    send_command(2, "moneyTransfer 4 5")  # Block 2
    wait_and_monitor(15, "P2 commits Block 2")
    
    # 3. Bring P3 back up (reloads local state from disk)
    send_command(3, "fixProcess")
    wait_and_monitor(5, "P3 fixed (reloaded state)")
    
    # 4. Trigger P3 to sync by proposing another block
    send_command(1, "moneyTransfer 5 1")  # Block 3
    wait_and_monitor(30, "P1 proposes Block 3, triggering P3's sync")
    
    # Final verification of P3's state
    send_command(3, "printBalance")
    send_command(3, "printBlockchain")
    wait_and_monitor(10, "Checking P3's final state after recovery & sync")
    
    balances = get_latest_balance(3)
    print(f"[CHECK] Balances after crash+recovery (node 3 view): {balances}")
    expected = {1: 89, 2: 110, 3: 95, 4: 105, 5: 101}
    print(f"crash recovery balances: {balances}")
    if balances != expected:
        print(f"[FAIL] Expected {expected}, got {balances}")
    else:
        print("[PASS] Crash+recovery balances are correct and node 3 is in sync.")
        


# --- Main Execution ---

if __name__ == "__main__":
    try:
        start_nodes()
        
        # Run tests sequentially
        test_sequential()
        test_concurrent()
        test_crash_recovery()
        
    except Exception as e:
        print(f"\n!!! An error occurred: {e} !!!")
    finally:
        cleanup()
