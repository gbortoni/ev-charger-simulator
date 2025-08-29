import asyncio
import websockets
from datetime import datetime, timezone
from ocpp.v16 import ChargePoint as CPBase
from ocpp.v16.enums import RegistrationStatus, AuthorizationStatus
from ocpp.v16 import call_result
from ocpp.routing import on

# NEW: DB imports
from database import get_async_session
from models import Charger, Transaction, MeterValue
from sqlalchemy import select, update
from pricing.engine import get_retail_price_kwh

class ChargePoint(CPBase):
    def __init__(self, id, connection, **kwargs):
        super().__init__(id, connection, **kwargs)
        # Store active transactions (in-memory)
        self.active_transactions = {}

    async def _get_or_create_charger(self, model=None, vendor=None, firmware=None, status="Accepted"):
        async with get_async_session() as session:
            result = await session.execute(select(Charger).where(Charger.cp_id == self.id))
            charger = result.scalar_one_or_none()
            if charger is None:
                charger = Charger(
                    cp_id=self.id,
                    vendor=vendor,
                    model=model,
                    firmware_version=firmware,
                    status=status,
                    last_heartbeat=None,
                )
                session.add(charger)
            else:
                # Update info if provided
                changed = False
                if model and charger.model != model:
                    charger.model = model; changed = True
                if vendor and charger.vendor != vendor:
                    charger.vendor = vendor; changed = True
                if firmware and charger.firmware_version != firmware:
                    charger.firmware_version = firmware; changed = True
                if status and charger.status != status:
                    charger.status = status; changed = True
                if changed:
                    session.add(charger)
            return charger

    @on('BootNotification')
    async def on_boot_notification(self, charge_point_model, charge_point_vendor, firmware_version=None, **kwargs):
        print(f"✅ Received BootNotification from {charge_point_model} by {charge_point_vendor}")

        # NEW: upsert charger
        await self._get_or_create_charger(
            model=charge_point_model,
            vendor=charge_point_vendor,
            firmware=firmware_version,
            status=str(RegistrationStatus.accepted.value if hasattr(RegistrationStatus, 'accepted') else "Accepted")
        )

        return call_result.BootNotification(
            current_time=datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
            interval=10,
            status=RegistrationStatus.accepted
        )

    @on('Authorize')
    async def on_authorize(self, id_tag, **kwargs):
        print(f"✅ Received Authorize request with idTag: {id_tag}")
        # You could persist auth attempts here if useful
        return call_result.Authorize(
            id_tag_info={
                'status': AuthorizationStatus.accepted
            }
        )

    @on('Heartbeat')
    async def on_heartbeat(self, **kwargs):
        print("❤️ Received Heartbeat")

        # NEW: update last_heartbeat
        async with get_async_session() as session:
            result = await session.execute(select(Charger).where(Charger.cp_id == self.id))
            charger = result.scalar_one_or_none()
            if charger:
                charger.last_heartbeat = datetime.now(timezone.utc).replace(tzinfo=None)
                session.add(charger)

        return call_result.Heartbeat(
            current_time=datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
        )

    @on('StartTransaction')
    async def on_start_transaction(self, connector_id, id_tag, meter_start, timestamp, **kwargs):
        print(f"⚡ Starting transaction on connector {connector_id}")
        print(f"   ID Tag: {id_tag}")
        print(f"   Initial meter reading: {meter_start} Wh")
        print(f"   Start time: {timestamp}")

        # Generate a unique transaction ID
        transaction_id = hash(f"{id_tag}{timestamp}{connector_id}") % 1000000

        # In-memory
        self.active_transactions[transaction_id] = {
            'id_tag': id_tag,
            'connector_id': connector_id,
            'start_time': datetime.fromisoformat(timestamp.replace('Z', '+00:00')),
            'meter_start': meter_start,
            'rate_per_kwh': 0.30
        }

        # NEW: persist Transaction
        async with get_async_session() as session:
            # ensure charger exists
            result = await session.execute(select(Charger).where(Charger.cp_id == self.id))
            charger = result.scalar_one_or_none()
            if charger is None:
                charger = Charger(cp_id=self.id, status="Accepted")
                session.add(charger)
                await session.flush()

            txn = Transaction(
                ocpp_transaction_id=transaction_id,
                cp_id=self.id,
                charger_id=charger.id,
                id_tag=id_tag,
                connector_id=connector_id,
                meter_start=meter_start,
                rate_per_kwh=0.30,
                start_time=datetime.fromisoformat(timestamp.replace('Z', '+00:00')).replace(tzinfo=None)
            )
            session.add(txn)

        return call_result.StartTransaction(
            transaction_id=transaction_id,
            id_tag_info={'status': AuthorizationStatus.accepted}
        )

    @on('MeterValues')
    async def on_meter_values(self, connector_id, transaction_id, meter_value, **kwargs):
        """
        Handle MeterValues and print the current $/kWh for the reading's timestamp.
        """
        if transaction_id not in self.active_transactions:
            # No known session; acknowledge to keep protocol happy
            return call_result.MeterValues()

        tx_local = self.active_transactions[transaction_id]

        # 1) Parse reading and prefer the meter value's own timestamp
        try:
            mv = meter_value[0]
            sampled = mv['sampled_value'][0]
            current_energy = int(sampled['value'])  # Wh

            ts_str = mv.get('timestamp')  # ISO8601 like "2025-08-15T12:34:56Z"
            if ts_str:
                price_ts = datetime.fromisoformat(ts_str.replace('Z', '+00:00')).astimezone(timezone.utc)
            else:
                price_ts = datetime.now(timezone.utc)
        except (KeyError, IndexError, ValueError) as e:
            print(f"⚠️ Could not parse meter value: {meter_value} ({e})")
            return call_result.MeterValues()

        # 2) Session stats
        energy_consumed = current_energy - tx_local['meter_start']
        energy_kwh = energy_consumed / 1000.0
        start_utc = tx_local['start_time'].astimezone(timezone.utc)
        session_duration = price_ts - start_utc

        # 3) Price at reading timestamp
        try:
            current_rate = await get_retail_price_kwh(price_ts)
        except Exception as e:
            print(f"⚠️ Price lookup failed at {price_ts.isoformat()}: {e}")
            current_rate = None

        if current_rate is None:
            # Fallback to static rate stored on the transaction (your existing default 0.30)
            current_rate = tx_local.get('rate_per_kwh', 0.30)

        # Keep your existing "total cost" logic as-is (based on tx_local rate)
        total_cost = energy_kwh * tx_local.get('rate_per_kwh', 0.30)

        # 4) Print update (with requested Current Rate line)
        print(f"📊 Charging Session Update (Transaction {transaction_id}):")
        print(f"   ⚡ Current Power: ~7.4 kW")
        print(f"   🔋 Energy Consumed: {energy_kwh:.3f} kWh")
        print(f"   ⏱️ Session Time: {str(session_duration).split('.')[0]}")
        print(f"    ***Current Rate: {current_rate:.3f} ($/kWh)***")
        print(f"   💰 Current Cost: ${total_cost:.2f}")
        print(f"   📈 Meter Reading: {current_energy} Wh")

        # 5) Persist the meter value using the reading timestamp (stored as naive UTC)
        try:
            async with get_async_session() as session:
                tx_id_row = await session.execute(
                    select(Transaction.id).where(
                        Transaction.ocpp_transaction_id == transaction_id,
                        Transaction.cp_id == self.id
                    )
                )
                tx_db_id = tx_id_row.scalar_one()
                mv_row = MeterValue(
                    transaction_id=tx_db_id,
                    cp_id=self.id,
                    connector_id=connector_id,
                    ts=price_ts.replace(tzinfo=None),  # naive UTC for DB
                    meter_reading_wh=current_energy
                )
                session.add(mv_row)
        except Exception as e:
            # Don't break OCPP flow if DB write fails
            print(f"⚠️ Failed to persist MeterValue: {e}")

        return call_result.MeterValues()


    @on('StopTransaction')
    async def on_stop_transaction(self, meter_stop, timestamp, transaction_id, **kwargs):
        if transaction_id in self.active_transactions:
            tx_local = self.active_transactions[transaction_id]
            end_time = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))

            energy_consumed = meter_stop - tx_local['meter_start']
            energy_kwh = energy_consumed / 1000
            session_duration = end_time - tx_local['start_time']
            total_cost = energy_kwh * tx_local['rate_per_kwh']

            print(f"🏁 Transaction {transaction_id} COMPLETED:")
            print(f"   👤 User: {tx_local['id_tag']}")
            print(f"   🔋 Total Energy: {energy_kwh:.3f} kWh")
            print(f"   ⏱️ Session Duration: {str(session_duration).split('.')[0]}")
            print(f"   💰 Final Cost: ${total_cost:.2f}")
            print(f"   📊 Meter: {tx_local['meter_start']} → {meter_stop} Wh")

            # NEW: finalize DB transaction
            async with get_async_session() as session:
                result = await session.execute(
                    select(Transaction).where(
                        Transaction.ocpp_transaction_id == transaction_id,
                        Transaction.cp_id == self.id
                    )
                )
                txn = result.scalar_one_or_none()
                if txn:
                    txn.meter_stop = meter_stop
                    txn.stop_time = end_time.replace(tzinfo=None)
                    session.add(txn)

            del self.active_transactions[transaction_id]

        return call_result.StopTransaction(
            id_tag_info={'status': AuthorizationStatus.accepted}
        )

async def handle(websocket, path):
    """WebSocket connection handler"""
    cp_id = path.strip('/')
    print(f"🔌 New connection from charger: {cp_id}")

    charge_point = ChargePoint(cp_id, websocket)

    try:
        await charge_point.start()
    except websockets.exceptions.ConnectionClosedOK:
        print(f"ℹ️ {cp_id} disconnected cleanly.")
    except websockets.exceptions.ConnectionClosedError:
        print(f"ℹ️ {cp_id} connection closed with error.")
    except Exception as e:
        print(f"❌ Unexpected error in handler: {e}")
    finally:
        print(f"🔌 Connection with {cp_id} ended")
