from ocpp.v16 import ChargePoint as CPBase
from ocpp.v16 import call
import asyncio
import websockets
from datetime import datetime, timezone
import random

# Try to import enums, but make them optional in case they're not available
try:
    from ocpp.v16.enums import Measurand, UnitOfMeasure, Location
    ENUMS_AVAILABLE = True
except ImportError:
    print("⚠️ OCPP enums not available - using string values")
    ENUMS_AVAILABLE = False

class SimpleChargePoint(CPBase):
    def __init__(self, id, connection, **kwargs):
        super().__init__(id, connection, **kwargs)
        self.current_transaction_id = None
        self.charging_power = 7.4  # kW - typical Level 2 charging
        self.meter_reading = 1500  # Starting meter reading in Wh
        
    async def send_boot_notification(self):
        """Send boot notification and return the response"""
        print("🔌 Sending BootNotification")
        boot_request = call.BootNotification(
            charge_point_model="SimModel-002",
            charge_point_vendor="SimVendor",
            firmware_version="v1.0.0"
        )
        
        boot_response = await self.call(boot_request)
        print(f"✅ BootNotification response: {boot_response.status}")
        return boot_response

    async def send_authorize(self):
        """Send authorize request and return the response"""
        print("🔐 Sending Authorize request")
        auth_request = call.Authorize(id_tag="EMPLOYEE_123")
        auth_response = await self.call(auth_request)
        print(f"✅ Authorize response: {auth_response.id_tag_info['status']}")
        return auth_response

    async def send_heartbeat(self):
        """Send a single heartbeat"""
        print("❤️ Sending Heartbeat")
        hb = call.Heartbeat()
        hb_response = await self.call(hb)
        print(f"❤️ Heartbeat response: {hb_response.current_time}")
        return hb_response

    async def send_start_transaction(self, connector_id=1, id_tag="EMPLOYEE_123", meter_start=None):
        """Send start transaction request"""
        if meter_start is None:
            meter_start = self.meter_reading
            
        print(f"⚡ Starting transaction on connector {connector_id}")
        start_request = call.StartTransaction(
            connector_id=connector_id,
            id_tag=id_tag,
            meter_start=meter_start,
            timestamp=datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
        )
        
        try:
            start_response = await self.call(start_request)
            self.current_transaction_id = start_response.transaction_id
            print(f"✅ StartTransaction response:")
            print(f"   Transaction ID: {start_response.transaction_id}")
            print(f"   Status: {start_response.id_tag_info['status']}")
            return start_response
        except Exception as e:
            print(f"❌ StartTransaction failed: {e}")
            return None

    async def send_meter_values(self):
        """Send current meter values during charging"""
        if not self.current_transaction_id:
            return
            
        # Simulate energy consumption (add some randomness for realism)
        power_variation = random.uniform(0.8, 1.2)  # ±20% power variation
        energy_increment = (self.charging_power * power_variation * 1000) / 360  # Wh per 10 seconds
        self.meter_reading += int(energy_increment)
        
        # Create meter values with fallback for missing enums
        if ENUMS_AVAILABLE:
            meter_values = call.MeterValues(
                connector_id=1,
                transaction_id=self.current_transaction_id,
                meter_value=[{
                    'timestamp': datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
                    'sampled_value': [{
                        'value': str(self.meter_reading),
                        'measurand': Measurand.energy_active_import_register,
                        'unit': UnitOfMeasure.wh,
                        'location': Location.outlet
                    }]
                }]
            )
        else:
            # Fallback using string values
            meter_values = call.MeterValues(
                connector_id=1,
                transaction_id=self.current_transaction_id,
                meter_value=[{
                    'timestamp': datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
                    'sampled_value': [{
                        'value': str(self.meter_reading),
                        'measurand': 'Energy.Active.Import.Register',
                        'unit': 'Wh',
                        'location': 'Outlet'
                    }]
                }]
            )
        
        await self.call(meter_values)
        
    async def send_stop_transaction(self):
        """Send stop transaction request"""
        if not self.current_transaction_id:
            print("❌ No active transaction to stop")
            return
            
        print(f"🛑 Stopping transaction {self.current_transaction_id}")
        stop_request = call.StopTransaction(
            meter_stop=self.meter_reading,
            timestamp=datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
            transaction_id=self.current_transaction_id
        )
        
        stop_response = await self.call(stop_request)
        print(f"✅ StopTransaction response: {stop_response.id_tag_info['status']}")
        self.current_transaction_id = None
        return stop_response

async def main():
    try:
        async with websockets.connect("ws://localhost:9000/SIM002") as ws:
            cp = SimpleChargePoint("SIM002", ws)
            
            # Start the charge point to begin message handling
            await asyncio.gather(
                cp.start(),  # This handles incoming messages
                simulate_charger_behavior(cp)  # This sends our messages
            )
    except Exception as e:
        print(f"❌ Connection failed: {e}")

async def simulate_charger_behavior(cp):
    """Simulate charger behavior by sending messages"""
    try:
        # Send boot notification
        await cp.send_boot_notification()
        
        # Send authorize request
        auth_response = await cp.send_authorize()
        
        # If authorized, start a transaction
        if auth_response.id_tag_info['status'] == 'Accepted':
            print("🔓 Authorization successful, starting transaction...")
            await asyncio.sleep(1)  # Small delay to simulate user plugging in
            
            transaction_response = await cp.send_start_transaction(
                connector_id=1, 
                id_tag="EMPLOYEE_123", 
                meter_start=cp.meter_reading
            )
            
            if transaction_response is None:
                print("❌ Failed to start transaction, stopping simulation")
                return
            
            transaction_id = transaction_response.transaction_id
            print(f"🔋 Transaction {transaction_id} started - energy is now flowing!")
            print(f"💡 Charging at {cp.charging_power} kW")
            
            # Simulate charging session with meter values
            charging_duration = 0
            max_charging_time = 6000  # 100 minutes for demo (normally would be much longer)
            
            while charging_duration < max_charging_time:
                await asyncio.sleep(10)  # Send meter values every 10 seconds
                await cp.send_meter_values()
                charging_duration += 10
                
                # Simulate user stopping charging early (30% chance every update)
                if charging_duration > 30000 and random.random() < 0.01:  # 10% chance to stop
                    print("🚗 User unplugged - stopping transaction...")
                    break
            
            # Stop the transaction
            await cp.send_stop_transaction()
            print("🏁 Charging session completed!")
            
        else:
            print(f"❌ Authorization failed: {auth_response.id_tag_info['status']}")
        
        # Continue with heartbeats after transaction ends
        print("💤 Charger now idle, sending heartbeats...")
        while True:
            await asyncio.sleep(30)  # Less frequent heartbeats when idle
            await cp.send_heartbeat()
            
    except Exception as e:
        print(f"❌ Error in charger simulation: {e}")

if __name__ == "__main__":
    asyncio.run(main())