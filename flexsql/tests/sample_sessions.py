# A stranger's own history: three made-up Claude Code sessions, with one fact in each that a search can be held to.
import json, os, uuid, datetime
home = os.path.expanduser('~/.claude/projects/-home-shop')
os.makedirs(home, exist_ok=True)
facts = [("why does checkout fail for gift cards", "The gift card total was rounded twice. I changed rounding in cart.py so it happens once.", "cart.py"),
         ("move the newsletter signup to the footer", "The signup form now sits in the footer template (\u2713 caf\u00e9 \u65e5\u672c\u8a9e), and the old sidebar block is removed.", "footer.html"),
         ("the nightly backup did not run", "The cron line pointed at an old folder. I fixed the path in backup.sh and ran it once.", "backup.sh")]
for n, (ask, answer, file) in enumerate(facts):
    sid, parent, lines = str(uuid.UUID(int=n + 1)), None, []
    at = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=3 - n)
    def line(kind, message, **more):
        global parent, at
        at += datetime.timedelta(seconds=20); u = str(uuid.uuid4())
        lines.append(dict(type=kind, uuid=u, parentUuid=parent, sessionId=sid, timestamp=at.isoformat().replace('+00:00', 'Z'),
                          cwd=os.path.expanduser('~/shop'), version='2.1.0', isSidechain=False, userType='external', message=message, **more))
        parent = u
    line('user', {'role': 'user', 'content': ask}, origin={'kind': 'human'})
    line('assistant', {'role': 'assistant', 'model': 'claude-sonnet-5', 'content': [{'type': 'tool_use', 'id': f'toolu_{n}', 'name': 'Edit', 'input': {'file_path': os.path.expanduser(f'~/shop/{file}'), 'old_string': 'a', 'new_string': 'b'}}]})
    line('user', {'role': 'user', 'content': [{'type': 'tool_result', 'tool_use_id': f'toolu_{n}', 'content': 'The file has been updated.'}]})
    line('assistant', {'role': 'assistant', 'model': 'claude-sonnet-5', 'content': [{'type': 'text', 'text': answer}]})
    open(f'{home}/{sid}.jsonl', 'w').write(''.join(json.dumps(x) + '\n' for x in lines))
print('wrote', len(facts), 'sessions')
