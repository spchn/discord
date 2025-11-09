import discord
from discord.ext import commands
from discord import app_commands
from discord.ui import Modal, TextInput
import random
import asyncio
import json
import requests
from datetime import datetime, timezone 
import os
from dotenv import load_dotenv 
import time

# --- LOAD ENVIRONMENT VARIABLES ---
load_dotenv()
TOKEN = os.getenv("DISCORD_TOKEN")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
FIREBASE_CREDENTIALS_JSON = os.getenv("FIREBASE_CREDENTIALS_JSON")

# --- FIREBASE INITIALIZATION ---
db = None
try:
    if not FIREBASE_CREDENTIALS_JSON:
        raise ValueError("FIREBASE_CREDENTIALS_JSON not set in environment.")

    firebase_credentials_dict = json.loads(FIREBASE_CREDENTIALS_JSON)
    from firebase_admin import credentials, initialize_app, firestore
    from google.auth.exceptions import DefaultCredentialsError

    cred = credentials.Certificate(firebase_credentials_dict)

    try:
        app = initialize_app()
    except ValueError:
        # Already initialized
        pass

    db = firestore.client()
    print("✅ Firebase initialized successfully.")

except (ValueError, DefaultCredentialsError, ImportError) as e:
    print(f"⚠️ Firebase init error: {e}. Firestore logging disabled.")
    db = None

# --- CONFIGURATION ---
MAX_HISTORY_FOR_DUPLICATE_CHECK = 100
guild_config_cache = {}
pending_feedback = {}

# --- DISCORD BOT SETUP ---
intents = discord.Intents.default()
intents.message_content = True
intents.guilds = True
intents.members = True
bot = commands.Bot(command_prefix="!", intents=intents)

APP_ID = "default-feedback-app-id"

# --- FIREBASE HELPERS ---
def _get_config_doc_ref(guild_id: int):
    return db.collection(f"artifacts/{APP_ID}/public/data/guild_configs").document(str(guild_id))

def _get_history_collection_ref(guild_id: int):
    return db.collection(f"artifacts/{APP_ID}/public/data/guild_configs/{guild_id}/user_feedback_history")

def _firestore_get_sync(ref_or_query):
    if hasattr(ref_or_query, 'stream'):
        return ref_or_query.stream()
    return ref_or_query.get()

def _firestore_set_sync(ref, data, merge):
    return ref.set(data, merge=merge)

def _firestore_add_sync(ref, data):
    return ref.add(data)

async def _get_guild_config(guild_id: int):
    if guild_id in guild_config_cache:
        return guild_config_cache[guild_id]
    if not db:
        return None
    try:
        doc = await bot.loop.run_in_executor(None, _firestore_get_sync, _get_config_doc_ref(guild_id))
        if doc and doc.exists:
            config = doc.to_dict()
            guild_config_cache[guild_id] = config
            return config
    except Exception as e:
        print(f"Firestore Error (get_config for {guild_id}): {e}")
    return None

async def _save_guild_config(guild_id: int, data: dict, merge: bool = True):
    current_config = guild_config_cache.get(guild_id, {})
    current_config.update(data)
    guild_config_cache[guild_id] = current_config
    if not db:
        print("Warning: Firestore not initialized. Config saved in memory only.")
        return
    try:
        await bot.loop.run_in_executor(None, _firestore_set_sync, _get_config_doc_ref(guild_id), data, merge)
    except Exception as e:
        print(f"Firestore Error (save_config for {guild_id}): {e}")

async def _log_feedback_status(guild_id: int, submitter_id: int, feedback_id: str, feedback_text: str, status: str, reason: str = None):
    if not db:
        return
    history_ref = _get_history_collection_ref(guild_id)
    log_data = {
        'submitter_id': str(submitter_id),
        'feedback_id': feedback_id,
        'status': status,
        'timestamp': datetime.now(timezone.utc),
        'message': feedback_text,
    }
    if reason:
        log_data['reason'] = reason
    try:
        await bot.loop.run_in_executor(None, _firestore_add_sync, history_ref, log_data)
    except Exception as e:
        print(f"Firestore Error (log_feedback_status for {guild_id}): {e}")

async def _get_user_stats(guild_id: int, user_id: int) -> dict:
    stats = {'total': 0, 'accepted': 0, 'rejected': 0}
    if not db:
        return stats
    history_ref = _get_history_collection_ref(guild_id)
    try:
        query = history_ref.where('submitter_id', '==', str(user_id))
        doc_stream = await bot.loop.run_in_executor(None, _firestore_get_sync, query)
        for doc in doc_stream:
            data = doc.to_dict()
            stats['total'] += 1
            if data.get('status') == 'accepted':
                stats['accepted'] += 1
            elif data.get('status') == 'rejected':
                stats['rejected'] += 1
        return stats
    except Exception as e:
        print(f"Firestore Query Error (get_user_stats for {user_id}): {e}")
        return stats

# --- GEMINI API HELPER ---
def generate_unique_id():
    while True:
        unique_id = ''.join(random.choices('0123456789ABCDEF', k=6))
        if unique_id not in pending_feedback:
            return unique_id

# --- FEEDBACK LOGIC ---
async def _execute_rejection(interaction, feedback_id, reason):
    if feedback_id not in pending_feedback:
        await interaction.response.send_message(f"❌ Feedback ID `{feedback_id}` already handled.", ephemeral=True)
        return
    item = pending_feedback.pop(feedback_id)
    guild_id = item['guild_id']
    await interaction.response.defer(ephemeral=True)
    await _log_feedback_status(guild_id, item['submitter_id'], feedback_id, item['message'], 'rejected', reason)
    config = await _get_guild_config(guild_id)
    rejected_channel = bot.get_channel(config.get('REJECTED_LOG_CHANNEL_ID')) if config else None
    if rejected_channel:
        embed = discord.Embed(title="❌ REJECTED: Feedback Logged", description=item['message'], color=discord.Color.dark_red())
        embed.add_field(name="Reason", value=reason, inline=False)
        embed.set_footer(text=f"Review ID: {feedback_id} | Rejected by: {interaction.user.name}")
        await rejected_channel.send(embed=embed)
    try:
        msg = await interaction.channel.fetch_message(interaction.message.id)
        await msg.edit(content=f"~~Feedback~~ - **[REJECTED by {interaction.user.name}]**", embed=None, view=None)
    except:
        pass
    await interaction.followup.send(f"🗑️ Feedback ID `{feedback_id}` rejected.", ephemeral=True)

async def _execute_acceptance(interaction, feedback_id, feedback_text):
    if feedback_id not in pending_feedback:
        await interaction.response.send_message(f"❌ Feedback ID `{feedback_id}` already handled.", ephemeral=True)
        return
    item = pending_feedback.pop(feedback_id)
    guild_id = item['guild_id']
    submitter_id = item['submitter_id']
    await interaction.response.defer(ephemeral=True)
    await _log_feedback_status(guild_id, submitter_id, feedback_id, feedback_text, 'accepted')
    config = await _get_guild_config(guild_id)
    accepted_history = config.get('accepted_history', []) if config else []
    accepted_history.append(feedback_text)
    accepted_history = accepted_history[-MAX_HISTORY_FOR_DUPLICATE_CHECK:]
    if config:
        await _save_guild_config(guild_id, {'accepted_history': accepted_history}, merge=True)
    todo_channel = bot.get_channel(config.get('TODO_LIST_CHANNEL_ID')) if config else None
    if todo_channel:
        embed = discord.Embed(title="✅ TO-DO: Accepted Feedback", description=feedback_text, color=discord.Color.green())
        embed.set_footer(text=f"Review ID: {feedback_id}")
        await todo_channel.send(embed=embed)
    try:
        msg = await interaction.channel.fetch_message(interaction.message.id)
        await msg.edit(content=f"~~Feedback~~ - **[ACCEPTED by {interaction.user.name}]**", embed=None, view=None)
    except:
        pass
    await interaction.followup.send(f"👍 Feedback ID `{feedback_id}` accepted.", ephemeral=True)

# --- MODALS AND BUTTON VIEWS ---
class AnonymousFeedbackModal(Modal, title='Submit Anonymous Feedback'):
    feedback_input = TextInput(label="Your Suggestion/Feedback", style=discord.TextStyle.paragraph, max_length=1500, required=True)
    async def on_submit(self, interaction):
        feedback_text = self.feedback_input.value
        guild_id = interaction.guild_id
        unique_id = generate_unique_id()
        pending_feedback[unique_id] = {'submitter_id': interaction.user.id, 'message': feedback_text, 'guild_id': guild_id}
        await interaction.response.send_message("✅ Feedback submitted. (Ephemeral, auto-delete in 10s)", ephemeral=True, delete_after=10)

class FeedbackButtonView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)
    @discord.ui.button(label="Leave Feedback/Suggestion", style=discord.ButtonStyle.green, custom_id="persistent_feedback_button")
    async def feedback_button_callback(self, interaction, button):
        await interaction.response.send_modal(AnonymousFeedbackModal())

# --- BOT EVENTS ---
@bot.event
async def on_ready():
    print(f"Logged in as {bot.user} (ID: {bot.user.id})")
    bot.add_view(FeedbackButtonView())

# --- RUN BOT ---
if TOKEN:
    bot.run(TOKEN)
else:
    print("FATAL: DISCORD_TOKEN not found in .env")
