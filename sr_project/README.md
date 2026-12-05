# Selective Repeat over an Unreliable Channel
Run in three terminals, in this order (Python 3, no dependencies):
1. python receiver.py --window 4
2. python channel.py --loss 0.3 --max-delay 0.5
3. python sender.py --window 4 --timeout 1.0 --count 12
