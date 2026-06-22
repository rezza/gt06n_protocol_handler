
const { calculateCRCKermit } = require('./calculate_kermit');

function parseGT60Location(hex) {
    const buffer = Buffer.from(hex, 'hex');
  
    // Timestamp
    const year = 2000 + buffer[4];
    const month = buffer[5];
    const day = buffer[6];
    const hour = buffer[7];
    const minute = buffer[8];
    const second = buffer[9];
    const timestamp = `${year}-${month}-${day} ${hour}:${minute}:${second}`;
  
    // Latitude & Longitude
    const latRaw = buffer.readUInt32BE(11);
    const lonRaw = buffer.readUInt32BE(15);
    const latitude = -(latRaw / 1800000);
    const longitude = lonRaw / 1800000;
  
    // Speed
    const speed = buffer[19];
  
    // Course and status
    const courseStatus = buffer.readUInt16BE(20);
    const heading = courseStatus & 0x03FF; // bits 0-9
  
    // MCC, MNC, LAC, Cell ID
    const mcc = buffer.readUInt16BE(22);
    const mnc = buffer[24];
    const lac = buffer.readUInt16BE(25);
    const cellId = buffer.readUIntBE(27, 3);
  
    return {
      timestamp,
      latitude,
      longitude,
      speed,
      heading,
      mcc,
      mnc,
      lac,
      cellId,
    };
}

function parseHeartbeatGT60(hex) {
    const buffer = Buffer.from(hex, 'hex');
  
    const protocol = buffer[3];
    if (protocol !== 0x23) {
      throw new Error('Not a heartbeat packet');
    }
  
    // Status bits
    const terminalInfo = buffer[4];
    const gpsTracking = (terminalInfo & 0b01000000) !== 0;
    const accOn = (terminalInfo & 0b00000010) !== 0;
  
    // Voltage
    const voltageRaw = buffer.readUInt16BE(5);
    const voltage = voltageRaw / 100.0;
  
    // GSM signal
    const gsmSignal = buffer[7];
  
    // Serial
    const serial = buffer.readUInt16BE(9);
  
    return {
      protocol: 'heartbeat',
      gpsTracking,
      accOn,
      voltage,
      gsmSignal,
      serial,
    };
}

function createHeartbeatResponse(serial) {
    const header = Buffer.from('7878', 'hex');
    const length = Buffer.from([0x05]); // 5 bytes
    const protocol = Buffer.from([0x23]);
    const serialBuf = Buffer.alloc(2);
    serialBuf.writeUInt16BE(serial);
  
    const crcBuf = calculateCRCKermit(dataForCRC);
    const tail = Buffer.from('0D0A', 'hex');
    return Buffer.concat([header, dataForCRC, crcBuf, tail]);
}

function handleHeartbeatPacket(hex) {
    const parsed = parseHeartbeatGT60(hex);
    const response = createHeartbeatResponse(parsed.serial);
  
    return {
      parsed,
      responseHex: response.toString('hex'),
      responseBuffer: response
    };
}

module.exports = {
    parseGT60Location,
    handleHeartbeatPacket
};