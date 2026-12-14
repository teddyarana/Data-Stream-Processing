import os
import shutil
import socket
import subprocess
import sys
import threading
import time

folder = os.path.dirname(os.path.abspath(__file__))
try:
    kafka_folder = os.path.expanduser("~/kafka_2.13-3.8.0")
except:
    kafka_folder = os.path.expanduser("~/kafka_2.13-3.8.0/kafka_2.13-3.8.0")

session = "kafka"

consumers = ["show-alerts.py", "show-updates.py","embed-alerts.py"]
producers = ["ingest-alerts.py", "ingest-updates.py"]


def broker_is_up():
    try:
        connection = socket.create_connection(("localhost", 9092), timeout=1)
        connection.close()
        return True
    except OSError:
        return False


def tmux(*arguments):
    subprocess.run(["tmux"] + list(arguments), stderr=subprocess.DEVNULL)


def print_output(name, process):
    for line in process.stdout:
        print("[{}] {}".format(name, line.rstrip()))


def start_in_this_terminal(name):
    process = subprocess.Popen([sys.executable, "-u", name], cwd=folder, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    thread = threading.Thread(target=print_output, args=(name, process), daemon=True)
    thread.start()
    return process


def tmux_output(*arguments):
    result = subprocess.run(["tmux"] + list(arguments), capture_output=True, text=True)
    return result.stdout.strip()


def pane_command(name):
    command = "{} -u {}".format(sys.executable, name)
    if name in producers:
        command = "sleep 8 && " + command
    return command + "; echo; echo script stopped, press Enter; read key"


def run_with_tmux():
    tmux("kill-session", "-t", session)

    rows = []
    if len(producers) > 0:
        rows.append(producers)
    if len(consumers) > 0:
        rows.append(consumers)

    first_panes = []
    for row_number in range(len(rows)):
        name = rows[row_number][0]
        if row_number == 0:
            pane = tmux_output("new-session", "-d", "-P", "-F", "#{pane_id}", "-s", session, "-x", "220", "-y", "60", "-c", folder, pane_command(name))
        else:
            pane = tmux_output("split-window", "-v", "-l", "70%", "-P", "-F", "#{pane_id}", "-t", first_panes[0], "-c", folder, pane_command(name))
        tmux("select-pane", "-t", pane, "-T", name)
        first_panes.append(pane)

    for row_number in range(len(rows)):
        names = rows[row_number]
        last_pane = first_panes[row_number]
        for i in range(1, len(names)):
            columns_left = len(names) - i + 1
            percent = 100 * (columns_left - 1) // columns_left
            last_pane = tmux_output("split-window", "-h", "-l", str(percent) + "%", "-P", "-F", "#{pane_id}", "-t", last_pane, "-c", folder, pane_command(names[i]))
            tmux("select-pane", "-t", last_pane, "-T", names[i])

    tmux("set-option", "-t", session, "pane-border-status", "top")
    tmux("set-option", "-t", session, "pane-border-format", " #{pane_title} ")
    tmux("set-option", "-t", session, "mouse", "on")
    subprocess.run(["tmux", "attach", "-t", session])


arguments = sys.argv[1:]
use_tmux = shutil.which("tmux") is not None and "--here" not in arguments
selected = []
for argument in arguments:
    if argument != "--here":
        selected.append(argument)

if len(selected) > 0:
    consumers = [name for name in consumers if name in selected]
    producers = [name for name in producers if name in selected]

broker = None
processes = []

try:
    if not broker_is_up():
        print("Starting Kafka broker (logs in broker.log)")
        log = open(os.path.join(folder, "broker.log"), "w")
        broker = subprocess.Popen([kafka_folder + "/bin/kafka-server-start.sh", kafka_folder + "/config/kraft/server.properties"], stdout=log, stderr=log)
        waited = 0
        while not broker_is_up() and waited < 60:
            time.sleep(1)
            waited += 1
        if not broker_is_up():
            print("Kafka broker did not start, see broker.log")
            sys.exit(1)
    else:
        print("Kafka broker already running")

    if use_tmux:
        print("Opening tmux, one pane per script (Ctrl+b then d to quit and stop everything)")
        run_with_tmux()
    else:
        if "--here" not in arguments:
            print("tmux not installed (sudo apt install tmux), all outputs in this terminal")
        for name in consumers:
            processes.append(start_in_this_terminal(name))
        time.sleep(8)
        for name in producers:
            processes.append(start_in_this_terminal(name))
        print("Everything is running, press Ctrl+C here to stop")
        while True:
            time.sleep(1)

except KeyboardInterrupt:
    print("Stopping")

finally:
    for process in processes:
        process.terminate()
    if use_tmux:
        tmux("kill-session", "-t", session)
    if broker is not None:
        broker.terminate()
        broker.wait()
