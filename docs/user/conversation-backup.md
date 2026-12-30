# Conversation backup

T3 Code can commit your conversations to a Git repository you own. It works with every agent, uses
no tokens, and gives you plain Markdown you can read, search, and keep.

1. Create an empty **private** repository, such as `conversations`, on GitHub or any Git host.
2. Make sure `git push` to its `main` branch works on the machine that runs your agents without
   asking for a password. A rule that requires pull requests on `main` blocks backups.
3. Open **Settings → Labs → Conversation backup** and paste its HTTPS or SSH address.

Each time a turn ends, even stopped or failed, the whole conversation is written to `<year>/<month>/<thread>.md` and
pushed to `main`. Several machines can share one repository.

- Messages are saved **in full**, including anything secret you or an agent wrote. Tool calls,
  attachments, and subagent conversations are not saved.
- Conversations from before you turned this on are saved after their next turn.
- The repository must be empty, or already hold a T3 Code backup, which its
  `.t3code-conversation-backup` file marks. Any other repository is left alone.
- An address cannot contain a password or token. Use an SSH key or a Git credential helper.
- To remove something you pushed by mistake, change the leaked secret, then rewrite the repository's
  history, keeping the marker file, or empty the repository. T3 Code does not push old history back,
  but a conversation you continue is saved in full again.
- T3 Code keeps a local copy in `conversation-backup` in its state folder, also after you delete a
  thread. It is removed when the next turn ends after you turn this off.
- If a push fails, the conversation stays on that machine and goes out when the next turn of any thread ends.
- Clear the address to stop. Nothing already pushed is removed, and deleting a thread in T3 Code
  does not delete it from the repository.
