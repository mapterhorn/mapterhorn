# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///

import os

def main():
    lines = []
    with open('keys.txt') as f:
        lines = f.readlines()
    tasks = set({})
    for line in lines:
        tasks.add(line.split('/')[-2])
    os.makedirs('tasks', exist_ok=True)
    for task in tasks:
        with open(f'tasks/{task}.todo', 'w') as f:
            f.write('')

if __name__ == '__main__':
    main()