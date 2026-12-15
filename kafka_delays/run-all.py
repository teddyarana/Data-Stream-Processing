import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from kafka.admin import KafkaAdminClient, NewTopic

folder = os.path.dirname(os.path.abspath(__file__))
try:
    kafka_folder = os.path.expanduser("~/kafka_2.13-3.8.0/kafka_2.13-3.8.0")
except:
    kafka_folder = os.path.expanduser("~/kafka_2.13-3.8.0")

session = "kafka"

consumers = ["show-alerts.py", "show-updates.py", "embed-alerts.py", "monitoring.py", "../rag/ask-question.py"]
producers = ["ingest-alerts.py", "ingest-updates.py"]

topic_names = ["sncf-alerts", "sncf-delays"]


def port_is_up(port):
    try:
        connection = socket.create_connection(("localhost", port), timeout=1)
        connection.close()
        return True
    except OSError:
        return False


def broker_is_up():
    return port_is_up(9092)


def ask_yes_no(question):
    while True:
        answer = input(question + " (y/n) : ").strip().lower()
        if answer == "y" or answer == "yes":
            return True
        if answer == "n" or answer == "no":
            return False


def prepare_topics(delete):
    admin = KafkaAdminClient(bootstrap_servers="localhost:9092")

    if delete:
        for name in topic_names:
            if name in admin.list_topics():
                admin.delete_topics([name])

        waited = 0
        while waited < 30:
            remaining = []
            for name in topic_names:
                if name in admin.list_topics():
                    remaining.append(name)
            if len(remaining) == 0:
                break
            time.sleep(1)
            waited += 1

    new_topics = []
    for name in topic_names:
        if name not in admin.list_topics():
            new_topics.append(NewTopic(name=name, num_partitions=1, replication_factor=1))
    if len(new_topics) > 0:
        admin.create_topics(new_topics)
    admin.close()


def stop_gently(process, name):
    process.terminate()
    try:
        process.wait(timeout=30)
    except subprocess.TimeoutExpired:
        print("{} does not stop, killing it".format(name))
        process.kill()
        process.wait()


def stop_requested(signal_number, frame):
    sys.exit(0)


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
            options = []
            if os.environ.get("GEMINI_API_KEY"):
                options = ["-e", "GEMINI_API_KEY=" + os.environ["GEMINI_API_KEY"]]
            pane = tmux_output("new-session", "-d", "-P", "-F", "#{pane_id}", "-s", session, "-x", "220", "-y", "60", "-c", folder, *options, pane_command(name))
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
chroma = None
processes = []

signal.signal(signal.SIGTERM, stop_requested)
signal.signal(signal.SIGHUP, stop_requested)

try:
    if not broker_is_up():
        print("Starting Kafka broker")
        broker = subprocess.Popen([kafka_folder + "/bin/kafka-server-start.sh", kafka_folder + "/config/kraft/server.properties"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        waited = 0
        while not broker_is_up() and waited < 60:
            time.sleep(1)
            waited += 1
        if not broker_is_up():
            print("Kafka broker did not start, run bin/kafka-server-start.sh by hand to see the error")
            sys.exit(1)
    else:
        print("Kafka broker already running")

    delete = ask_yes_no("Delete the old messages of the topics {} ?".format(topic_names))
    prepare_topics(delete)

    if "embed-alerts.py" in consumers or "../rag/ask-question.py" in consumers:
        if not port_is_up(8000):
            chroma_path = os.path.join(folder, "..", "rag", "chroma_db")
            if os.path.exists(chroma_path):
                if ask_yes_no("Delete the Chroma database (the alerts will be embedded again) ?"):
                    shutil.rmtree(chroma_path)
                    admin = KafkaAdminClient(bootstrap_servers="localhost:9092")
                    try:
                        admin.delete_consumer_groups(["embed-alerts"])
                    except Exception:
                        pass
            print("Starting Chroma server")
            chroma_program = os.path.join(os.path.dirname(sys.executable), "chroma")
            chroma = subprocess.Popen([chroma_program, "run", "--path", chroma_path, "--port", "8000"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            waited = 0
            while not port_is_up(8000) and waited < 60:
                time.sleep(1)
                waited += 1
            if not port_is_up(8000):
                print("Chroma server did not start, run chroma run --path ../rag/chroma_db by hand to see the error")
                sys.exit(1)
        else:
            print("Chroma server already running")

        subprocess.run([sys.executable, "-u", os.path.join(folder, "..", "rag", "clean-db.py")], cwd=os.path.join(folder, "..", "rag"))

    if use_tmux:
        print("Opening tmux, one pane per script (Ctrl+b then d to quit and stop everything)")
        run_with_tmux()
    else:
        if "--here" not in arguments:
            print("tmux not installed (sudo apt install tmux), all outputs in this terminal")
        for name in consumers:
            if name == "../rag/ask-question.py":
                print("{} needs a keyboard, run it by hand in another terminal".format(name))
                continue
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
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    for process in processes:
        stop_gently(process, "script")
    if use_tmux:
        tmux("kill-session", "-t", session)
        time.sleep(2)
    if chroma is not None:
        stop_gently(chroma, "Chroma")
    if broker is not None:
        stop_gently(broker, "Kafka")
