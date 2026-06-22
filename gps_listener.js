// Import dependencies
const admin = require("firebase-admin");
const net = require('net');
const express = require('express');
const http = require('http');
const fs = require('fs');
const { Server } = require('socket.io');
const mysql = require('mysql2');
const { parseGT60Location, handleHeartbeatPacket } = require('./parser_gt60');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const serviceAccount = require("./kulacak-admin.json");
 
admin.initializeApp({
  credential: admin.credential.cert(serviceAccount),
}); 

// Koneksi ke database MySQL
const pool = mysql.createPool({ //mysql.createConnection({
    host: '127.0.0.1',
    user: 'developer',
    password: 'Bolabola2@',
    database: 'kulacaktracker',
    waitForConnections: true,
    connectionLimit: 10, // Batas jumlah koneksi
    queueLimit: 0,  
});


// db.connect((err) => {
//     if (err) {
//         writeLog('Koneksi ke database gagal:', err);
//         writeLog(err);
//     } else {
//         writeLog('Terhubung ke database MySQL');
//     }
// });


// TCP server configuration
const tcpHost = '147.93.27.140';
const tcpPort = 8841;


const gpsClients = {};

// Create TCP server
const tcpServer = net.createServer((socket) => {
    writeLog(`New TCP client connected: ${socket.remoteAddress}:${socket.remotePort}`);
    const clientIP = socket.remoteAddress;
    const clientPort = socket.remotePort;
    socket.on('data',  async (data) => {
        const startTime = Date.now();
        const rawData = data.toString('hex');

        writeLog(`Data received: ${clientIP}:${clientPort} :: ${rawData}`);

        let response = 'ACK'; // Default response
        let command = "";
        let imei = "";
        
        // writeLogDebug(`Data from test device received: ${clientIP}:${clientPort} :: ${rawData}`);
        if(rawData.includes("0867111064104455")){
            writeLogDebug(`------ 0867111064104455 received: ${clientIP}:${clientPort} :: ${rawData}`);
        }


        const infoDevice = await querySelect(`select k.id, k.imei
            from gps_login_info gli
            left join realtime_data k on gli.imei = k.imei
            where clientIP = "${clientIP}" and clientPort = "${clientPort}"
            AND gli.created_at >= NOW() - INTERVAL 1 DAY
            order by gli.created_at desc;`);

        if(infoDevice != null && infoDevice.length > 0){
            // Simpan socket GPS berdasarkan ID unik (misalnya dari paket pertama)
            imei = infoDevice[0]["imei"];
            const deviceId = "GT06N-" + infoDevice[0]["imei"];
            if(deviceId == "GT06N-0867111064104455"){
                gpsClients[deviceId] = socket;
                socket.deviceId = deviceId;
                writeLogDebug(`📡 ------ Active connection from: ${deviceId} ${rawData}`);
                const allDeviceIds = Object.keys(gpsClients);
                writeLogDebug(`🤝 ------ All active device IDs: ${allDeviceIds.join(", ")}`);
            }
        }

        try {
            storeLogToDB(rawData, clientIP, clientPort);
            if (rawData.startsWith('7878')) {
                
                //7878 0a 13 0006040002 000c ce41 0d0a
                const length = parseInt(rawData.substring(4, 6), 16);
                const payload = rawData.substring(6, 6 + length * 2);
                const checksum = rawData.slice(-4);
                const protocolNumber = payload.substring(0, 2);

                writeLog(`Payload: ${payload}`);
                writeLog(`Checksum: ${checksum}`);

                // Process and validate data
                response = processData(rawData, payload, clientIP, clientPort, imei);
            }else if(rawData.startsWith('7979')){   
                // Information Transmission Packet

                //7979 0084 94 04414c4d313d37353b414c4d323d44353b414c4d333d35463b535441313d34303b4459443d30313b534f533d303831313531353636352c2c3b43454e5445523d303831313531353636353b46454e43453d46656e63652c4f46462c302c302e3030303030302c302e3030303030302c3330302c494e206f72204f55542c313b 000d 753d 0d0a
                const length = parseInt(rawData.substring(4, 8), 16);
                const payload = rawData.substring(8, 8 + length * 2);
                const checksum = rawData.slice(-4);

                writeLog(`Payload: ${payload}`);
                writeLog(`Checksum: ${checksum}`);
                checkDataKendaraan(clientIP, clientPort, 0, 0, 0, 0);

            }else if(rawData.startsWith('2601')){
                // custom command from mobile app
                // command 1 menyalakan, 0 mematikan mesin
                const packet = rawData.substring(4);
                const data = packet.split("aa");
                const res = sendCommandToGPS("GT06N-"+data[0], data[1]);
                socket.write(res);
                writeLog(`Response sent: ${res}`);
            }else if(rawData.startsWith('2602')){
                // custom command from mobile app
                // command 1 menyalakan, 0 mematikan mesin
                writeLog(`paket: ${rawData.substring(4)}`);
                const checkSum = calculateCRCKermit(rawData.substring(4));
                response = checkSum;
            }
        } catch (err) {
            console.error('Error processing data:', err);
	        writeLog(`Error processing data: ${err}`);
        }


        if(response != ""){
            const responseBuffer = Buffer.from(response, 'hex');
            socket.write(responseBuffer);
            writeLog(`Response sent: ${response}`);
        }

        const endTime = Date.now();
        writeLog(`Execution time: ${(endTime - startTime) / 1000} seconds`);

    });

    socket.on("custom_pong", (message) => {
        console.log("Received:", message);
    });
    
    socket.on('error', (err) => {
        if (socket.deviceId) {
            writeLogDebug(`❌ TCP client ${socket.deviceId} disconnected: ${socket.remoteAddress}:${socket.remotePort}`);
            delete gpsClients[socket.deviceId];
        }

    });

    socket.on('close', () => {
        if (socket.deviceId) {
            writeLogDebug(`❌ TCP client ${socket.deviceId} disconnected: ${socket.remoteAddress}:${socket.remotePort}`);
            delete gpsClients[socket.deviceId];
        }
    });
});

// Fungsi untuk mengirim ping dan menunggu respons
function sendCommandToGPS(deviceId, command) {
    const allDeviceIds = Object.keys(gpsClients);
    writeLogDebug(`1 ------ All active device IDs: ${allDeviceIds.join(", ")}`);
    writeLogDebug(`⏳ ------ Preparing to send command to: ${deviceId}`);
    const allDeviceIds2 = Object.keys(gpsClients);
    writeLogDebug(`2 ------ All active device IDs: ${allDeviceIds2.join(", ")}`);
    if (gpsClients[deviceId]) {
        const pingPacket = Buffer.from(command, "hex");
        gpsClients[deviceId].write(pingPacket);
        writeLogDebug(`📡 ------ Data to send: ${command}`);
        writeLogDebug(`📡 ------ Sent data to: ${deviceId}`);
        // Tunggu 5 detik untuk respons
        setTimeout(() => {
            writeLogDebug(`⏳ Waiting for heartbeat reply from ${deviceId}...`);
        }, 5000);
        return "Command Sent, please wait for the response";
    } else {
        writeLogDebug(`❌ No active connection for ${deviceId}`);
        return "No active connection";
    }
}

// Start TCP server
tcpServer.listen(tcpPort, tcpHost, () => {
    writeLog(`TCP server listening on ${tcpHost}:${tcpPort}`);
});

// Function to process and parse GPS data
function processData(rawData, payload, ip, port, imei) {
    // Example: Parse and return a hex response
    const protocolNumber = payload.substring(0, 2);
    if (protocolNumber === '01') {
        //7878 0d 01 0353701095586737 000c 4b7c 0d0a
        //        01 0353701095586737 000c 4b7c
        const terminalId = payload.substring(2, 18);
        const serialNumber = payload.substring(18, 22);

        writeLog(`Terminal ID: ${terminalId}`);
        writeLog(`Serial Number: ${serialNumber}`);

        const responsePayload = `05${protocolNumber}${serialNumber}`;
        const checksum = calculateCRCKermit(responsePayload);
        const response = `7878${responsePayload}${checksum}0d0a`;

        storeLoginToDB(ip, port, payload, terminalId, response)

        return response;
    }
    else if (protocolNumber === '12') {
        //7878 1f 12 180c1f050f27 c4 00d8351a 0c1687e0 00 5073 01fe 0a 3f05 002731 0004 f4b7 0d0a
        //        12 180c1f050f27 c4 00d8351a 0c1687e0 00 5073 01fe 0a 3f05 002731 0004 f4b7 0d0a
        //        12 19010c15010b d3 00cf1957 0bf66eb0 51 d121 01fe0a3e9a0081e50b677cd4
        // Date & Time  180c1f050f27 
        // GPS Information Satellites c4
        // Latitude 00d8351a 
        // Longitude 0c1687e0
        // Speed 00
        // Heading, Status 5073
        // MCC 01fe
        // MNC 0a
        // LAC 3f05
        // Cell ID 002731
        
        
        var dateTime = payload.substring(2, 14);
        var gpsSatellites = payload.substring(14, 16);
        var latitude = payload.substring(16, 24);
        var longitude = payload.substring(24, 32);
        var speed = payload.substring(32, 34);
        var headingStatus1 = payload.substring(34, 36);
        var headingStatus2 = payload.substring(36, 38);
        var mcc = payload.substring(38, 42);
        var mnc = payload.substring(42, 44);
        var lac = payload.substring(44, 48);
        var cellId = payload.substring(48, 54);
        var serialNumber = payload.substring(54, 58);


        //parsing date
        const hexArray = dateTime.match(/.{1,2}/g);
        const decimalValues = hexArray.map(hex => parseInt(hex, 16));
        dateTime = `${decimalValues[0]}/${decimalValues[1]}/${decimalValues[2]} ${decimalValues[3]}:${decimalValues[4]}:${decimalValues[5]}`;

        latitude = parsingLatitudeHex(latitude);
        longitude = parsingLongitudeHex(longitude);
        // writeLog(`dateTime: ${dateTime}`);
        // writeLog(`gpsSatellites: ${gpsSatellites}`);
        // writeLog(`latitude: ${latitude}`);
        // writeLog(`longitude: ${longitude}`);
        // writeLog(`speed: ${parseInt(speed, 16)}`);

        // writeLog(`Heading ---------`);
        const headingData = parsingHeadingStatus(parseInt(headingStatus1, 16), parseInt(headingStatus2, 16));
        // writeLog(`Real-time GPS: ${headingData[0]}`);
        // writeLog(`GPS Fixed: ${headingData[1]}`);
        // writeLog(`Longitude: ${headingData[2] ? 'East' : 'West'}`);
        // writeLog(`Latitude: ${headingData[3] ? 'North' : 'South'}`);
        // writeLog(`Heading: ${headingData[4]}°`);
        // writeLog(`---------`);

        // // writeLog(`headingStatus: ${headingStatus}`);
        // writeLog(`mcc: ${mcc}`);
        // writeLog(`mnc: ${mnc}`);
        // writeLog(`lac: ${lac}`);
        // writeLog(`cellId: ${cellId}`);

        storeLocationToDB(ip, port, -1,  payload,  dateTime,  gpsSatellites,  latitude,  longitude,  parseInt(speed, 16),  headingData[0],  headingData[1],  headingData[2],  headingData[3],  headingData[4],  mcc,  mnc,  lac,  cellId, imei);

        return `ACK`;
    }
    else if (protocolNumber === '13') {
        // GT06n
        //7878 0a 13 00 06 04 0002 0003 36b6 0d0a
        //        13 00 06 04 0002 0003 36b6
        // Terminal Info Content 00 
        // Voltage Level 06 
        // GSM Signal Strength 04 
        // Alarm / Language 00 02 
        
        const terminalInfoContent = payload.substring(2, 4);
        const voltageLevel = payload.substring(4, 6);
        const gsmSignalStrength = payload.substring(6, 8);
        const alarmOrLanguage = payload.substring(8, 12);
        const serialNumber = payload.substring(12, 16);

        const terminalDouble = parseInt(terminalInfoContent, 16);
        const binaryByte1 = terminalDouble.toString(2).padStart(8, '0'); // 00010101
        
        const fuel = binaryByte1[0]; // 1: Fuel and electricity disconnected, 0: Fuel and electricity connected
        const gps = binaryByte1[1]; // 1: GPS positioned, 0: GPS not positioned
        
        const alarm = `${binaryByte1[2]}${binaryByte1[3]}${binaryByte1[4]}`;
        const bit2 = binaryByte1[5]; // 1: Power connected for charging, 0: not connected to the power supply for charging
        const bit1 = binaryByte1[6]; // 1: ACC high, 0: ACC low
        const bit0 = binaryByte1[7]; // 1: Activate Anti-Theft ( Armed ), 0: Deactivate Anti-Theft ( Disarmed )

        
        // writeLog(`Terminal Info Content: ${terminalInfoContent}`);
        // writeLog(`-- ${binaryByte1}`);
        // writeLog(`-- Fuel and electricity ${fuel}: ${fuel === '1' ? 'disconnected' : "connected"}`);
        // writeLog(`-- GPS ${gps}: ${gps === '1' ? 'positioned' : "not positioned"}`);
        // writeLog(`-- alarm ${alarm}`);
        // writeLog(`-- Power ${bit2}: ${bit2 === '1' ? 'connected' : "not connected to the power supply"} for charging`);
        // writeLog(`-- ACC ${bit1}: ${bit1 === '1' ? 'high' : "low"}`);
        // writeLog(`-- Anti-Theft ${bit0}: ${bit0 === '1' ? 'Activate ( Armed )' : "Deactivate ( Disarmed )"}`);

        // writeLog(`Voltage Level: ${voltageLevel}`);
        // writeLog(`GSM Signal Strength: ${gsmSignalStrength}`);
        // writeLog(`Alarm / Language: ${alarmOrLanguage}`);
        // writeLog(`Serial Number: ${serialNumber}`);
        
        storeHeartbeatToDB(ip, port, payload, fuel, gps, alarm, parseInt(bit2), parseInt(bit1), parseInt(bit0), parseInt(voltageLevel, 16), parseInt(gsmSignalStrength), alarmOrLanguage, imei);

        const responsePayload = `05${protocolNumber}${serialNumber}`;
        const checksum = calculateCRCKermit(responsePayload);
        return `7878${responsePayload}${checksum}0d0a`;
    }
    else if (protocolNumber === '15') {
        // GT06n
        const commandContentHex = payload.substring(12, payload.length - 8); // Isi pesan dalam HEX 
        const message = hexToAscii(commandContentHex);
        writeLog(`📦 Content response : ${message}`);
        updateResponse(ip, port, message);
    }else if (protocolNumber === '22'){
        // GT60
        const parsed = parseGT60Location(rawData);
        storeLocationToDB(ip, port, -1,  payload,  parsed.timestamp,  "",  parsed.latitude,  parsed.longitude,  
            parseInt(parsed.speed, 16),  1,  1,  0,  0,  
            parsed.heading,  parsed.mcc,  parsed.mnc,  parsed.lac,  parsed.cellId, imei);
    }else if (protocolNumber === '23'){
        // GT60
        const parsed = handleHeartbeatPacket(rawData);
        storeHeartbeatToDB(ip, port, payload, 0, parsed.gpsTracking, 0, parsed.accOn, parsed.accOn, 
            0, parsed.voltage, parsed.gsmSignal, 0);
        return parsed.responseHex;
    }
    return 'ACK';
}


async function updateResponse(clientIP, clientPort, message){
    const infoDevice = await querySelect(`select k.id as idcar, k.nomor_imei, k.plat_nomor, ak.fcm_token
        from gps_login_info gli
        left join kendaraan k on gli.imei = k.nomor_imei
        left join akun_konsumen ak on k.konsumen_id = ak.konsumen_id
        where clientIP = "${clientIP}" and clientPort = "${clientPort}";`);
    if(infoDevice != null && infoDevice.length > 0){
        // Simpan socket GPS berdasarkan ID unik (misalnya dari paket pertama)
        updateResponseCommand(infoDevice[0]["idcar"], clientIP, clientPort, 2, message);
        if(infoDevice[0].fcm_token != null && infoDevice[0].fcm_token != ""){
            sendFCM("Command to "+infoDevice[0].plat_nomor, message, infoDevice[0].fcm_token)
        }
    }
}

function hexToAscii(hex) {
    let str = "";
    for (let i = 0; i < hex.length; i += 2) {
        str += String.fromCharCode(parseInt(hex.substr(i, 2), 16));
    }
    return str;
}

function parsingLatitudeHex(hexValue){

    // Konversi hexadecimal ke desimal
    const decimalValue = parseInt(hexValue, 16);

    // Bagi dengan 30000 untuk mendapatkan menit desimal
    const decimalMinutes = decimalValue / 30000;

    // Konversi ke derajat desimal
    const degrees = Math.floor(decimalMinutes / 60);
    const minutes = decimalMinutes % 60;

    // Gabungkan hasil derajat dan menit, tambahkan tanda negatif
    const latitude = -(degrees + (minutes / 60));


    return latitude.toFixed(8);
}

function parsingLongitudeHex(hexValue){

    // Konversi hexadecimal ke desimal
    const decimalValue = parseInt(hexValue, 16);

    // Bagi dengan 30000 untuk mendapatkan menit desimal
    const decimalMinutes = decimalValue / 30000;

    // Konversi ke derajat desimal
    const degrees = Math.floor(decimalMinutes / 60);
    const minutes = decimalMinutes % 60;

    // Gabungkan hasil derajat dan menit, tambahkan tanda negatif
    const longitude = degrees + (minutes / 60);


    return longitude.toFixed(8);
}

function parsingHeadingStatus(byte1,byte2){

    // Convert to binary strings
    const binaryByte1 = byte1.toString(2).padStart(8, '0'); // 00010101
    const binaryByte2 = byte2.toString(2).padStart(8, '0'); // 01001100

    // Extract individual bits from Byte 1
    const bit7 = binaryByte1[0];
    const bit6 = binaryByte1[1];
    const bit5 = binaryByte1[2];
    const bit4 = binaryByte1[3];
    const bit3 = binaryByte1[4];
    const bit2 = binaryByte1[5];
    const bit1 = binaryByte1[6];
    const bit0 = binaryByte1[7];


    // Decode GPS information from Byte 1
    const isRealTimeGPS = bit5 === '1';
    const isGPSFixed = bit4 === '1';
    const isEastLongitude = bit3 === '0'; // 0 = East, 1 = West
    const isNorthLatitude = bit2 === '1'; // 1 = North, 0 = South

    // Extract heading (last 10 bits)
    const binaryHeading = binaryByte1.slice(6) + binaryByte2; // Combine bits 6-7 of Byte 1 and 0-5 of Byte 2
    const heading = parseInt(binaryHeading, 2); // Convert binary to decimal

    return [isRealTimeGPS, isGPSFixed, isEastLongitude, isNorthLatitude, heading];
}



function sendCommandToDevice(DEVICE_IP, DEVICE_PORT, commandHex){
    writeLog("  --------------------   "+DEVICE_PORT+ "=====> persiapan kirim command "+DEVICE_IP+":"+DEVICE_PORT);
    // return new Promise((resolve, reject) => {

        // Buat koneksi TCP ke perangkat GT06N
        const client = new net.Socket();
        client.connect(DEVICE_PORT, DEVICE_IP, () => {

            writeLog("  --------------------   "+DEVICE_PORT+"=====> Terhubung ke perangkat GT06N");

            // Konversi HEX String ke Buffer
            const bufferCommand = Buffer.from(commandHex, "hex");

            // Kirim perintah ke perangkat
            client.write(bufferCommand);
            writeLog("  --------------------   "+DEVICE_PORT+"=====> Command Engine Start dikirim: "+commandHex);
            // resolve(commandHex);
        });

        // Tangani respon dari perangkat
        client.on("data", (data) => {
            writeLog("  --------------------   "+DEVICE_PORT+"=====> Respon dari perangkat:"+data.toString("hex"));
            // resolve(data.toString("hex"));
        });

        // Tangani error
        client.on("error", (err) => {
            writeLog("  --------------------   "+DEVICE_PORT+"=====> Error sending command :"+err.message);
            // reject("❌ Query Error: " + err);
        });

        // Tutup koneksi setelah 10 detik
        setTimeout(() => {
            writeLog("  --------------------   "+DEVICE_PORT+"=====> memutukan koneksi kirim commant :");
            // reject("Error Sendding command: " + err);
            client.end();
        }, 30000);
    // });
}


function storeLogToDB(data, ip, port){
    const query = 'INSERT INTO gps_logs (clientIP, clientPort, data, created_at, updated_at) VALUES (?, ?, ?, NOW(), NOW())';
    queryInsert(query, [ip, port, data]);
}

function storeLoginToDB(clientIP, clientPort, payload, imei, response){
    const query = 'INSERT INTO gps_login_info (clientIP, clientPort, payload, imei, response, created_at) VALUES (?, ?, ?, ?, ?, NOW())';
    queryInsert(query, [clientIP, clientPort, payload, imei, response]);
}

function storeLocationToDB(ip, port, logID,  payload,  dateTime,  gpsSatellites,  latitude,  longitude,  speed,  realtimeGPS,  gpsFixed,  headingLat,  headingLon,  heading,  mcc,  mnc,  lac,  cellid, imei){
    const query = 'INSERT INTO gps_location (clientIP, clientPort, logID,  payload,  dateTime,  gpsSatellites,  latitude,  longitude,  speed,  realtimeGPS,  gpsFixed,  headingLat,  headingLon,  heading,  mmc,  mnc,  lac,  cellid, createdAt, imei) VALUES (?, ?, ?,  ?, ?,  ?,  ?,  ?,  ?,  ?,  ?,  ?,  ?,  ?,  ?,  ?,  ?,  ?, NOW(), ?)';
    queryInsert(query, [ip, port, logID,  payload,  dateTime,  gpsSatellites,  latitude,  longitude,  speed,  realtimeGPS,  gpsFixed,  headingLat,  headingLon,  heading,  mcc,  mnc,  lac,  cellid, imei]);
    storeDataRealTimeLocation(ip, port, dateTime, latitude, longitude, heading, speed);
    checkDataKendaraan(ip, port, 1, latitude,  longitude, speed);
}

function storeHeartbeatToDB(clientIP, clientPort, payload, fuelElectricity, gpsStatus, alarmStatus, powerStatus, accStatus, antiTheftStatus, voltageLevel, gsmSignal, alarmLanguage, imei){
    const query = 'INSERT INTO gps_heartbeat (clientIP, clientPort, payload, fuelElectricity, gpsStatus, alarmStatus, powerStatus, accStatus, antiTheftStatus, voltageLevel, gsmSignal, imei, alarmLanguage, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())';
    queryInsert(query, [clientIP, clientPort, payload, fuelElectricity, gpsStatus, alarmStatus, powerStatus, accStatus, antiTheftStatus, voltageLevel, gsmSignal, imei, alarmLanguage]);
    storeDataRealTimeHeartbeat(clientIP, clientPort, fuelElectricity, gpsStatus, alarmStatus, powerStatus, accStatus, antiTheftStatus,voltageLevel, gsmSignal);
    checkDataKendaraan(clientIP, clientPort, 0, -7.938062856820361, 112.64294045913287, 150);
}

async function storeAlertGeoFenceToDB(idkendaraan, idgeofence, distance, latitude,  longitude){
    const query = 'INSERT INTO alert_geofence (idkendaraan, idgeofence, distance, latitude,  longitude, created_at) VALUES (?, ?, ?, ?, ?, NOW())';
    await queryInsert(query, [idkendaraan, idgeofence, distance, latitude,  longitude]);
    sendAlertGeoFence();
}

async function storeAlertSettingsToDB(idkendaraan, message, latitude,  longitude, speed, heading){
    const query = 'INSERT INTO alert_settings (idkendaraan, message, latitude,  longitude, created_at) VALUES (?, ?, ?, ?, NOW())';
    await queryInsert(query, [idkendaraan, message, latitude,  longitude]);
    sendAlertSetting();
}


async function storeDataRealTimeLocation(ip, port, dateTime, latitude, longitude, heading, speed){
    const imei = await getImeiFromIp(ip, port);
    if(imei !== ""){
        const lastData = await getLastData(imei);
        var justStopped = false;
        let newOdometer = 0;

        if(lastData != null) { 
            if(speed > 0){
                justStopped = true;
            }

            if(lastData.latitude != null && lastData.longitude != null){
                // Hitung jarak dari posisi sebelumnya
                const distance = haversineDistance(
                    lastData.latitude,
                    lastData.longitude,
                    latitude,
                    longitude
                );
                // Tambah jarak ke odometer lama
                if(distance < 2){
                    newOdometer = (lastData.odometer || 0) + distance;
                }
            }
        }
        
        const isExist = await isRealtimeDataExist(imei);
        if(isExist){ 
            const gpsDate = parseGpsDate(dateTime);
            const lastGpsDate = new Date(lastData.lastLocFromGPS);

            // Bandingkan
            if (gpsDate > lastGpsDate) {
                // writeLogDebug(`📌 Data GPS lebih baru: ${gpsDate} > ${lastGpsDate}`);
                // simpan/update data
 
                const query = justStopped ? 
                    'UPDATE realtime_data SET lastLocation = NOW(), lastStopped = NOW(), latitude = ?, longitude = ?, heading = ?, speed = ?, odometer = ?, lastLocFromGPS = ? WHERE imei = ?' 
                    : 'UPDATE realtime_data SET lastLocation = NOW(), latitude = ?, longitude = ?, heading = ?, speed = ?, odometer = ?, lastLocFromGPS = ? WHERE imei = ?';
                await queryInsert(query, [latitude, longitude, heading, speed, newOdometer, dateTime, imei]);
            } else {
                // writeLogDebug(`⏪ Data lama diabaikan: ${dateTime} ${gpsDate} <= ${lastGpsDate}`);
            }
        }else{
            const query = justStopped ?
                'INSERT INTO realtime_data (imei, lastLocation, latitude, longitude, heading, speed, lastStopped, odometer, lastLocFromGPS) VALUES (?, NOW(), ?, ?, ?, ?, NOW(), ?, ?)'
                : 'INSERT INTO realtime_data (imei, lastLocation, latitude, longitude, heading, speed, odometer, lastLocFromGPS) VALUES (?, NOW(), ?, ?, ?, ?, ?, ?)';
            await queryInsert(query, [imei, latitude, longitude, heading, speed, newOdometer, dateTime]);
        }
    }
}

function parseGpsDate(dateStr) {
  // Cek apakah format pakai "/" (YY/MM/DD) atau "-" (YYYY-M-D)
  if (dateStr.includes("/")) {
    // Format: "25/9/11 11:33:38"
    const [datePart, timePart] = dateStr.split(" ");
    const [yy, mm, dd] = datePart.split("/").map(Number);
    const [hh, mi, ss] = timePart.split(":").map(Number);
    const year = 2000 + yy;
    return new Date(year, mm - 1, dd, hh, mi, ss);
  } else if (dateStr.includes("-")) {
    // Format: "2025-9-11 12:8:38" atau "2006-1-26 12:8:51"
    const [datePart, timePart] = dateStr.split(" ");
    const [y, m, d] = datePart.split("-").map(num => num.padStart(2, "0"));
    const [hh, mi, ss] = timePart.split(":").map(num => num.padStart(2, "0"));
    return new Date(`${y}-${m}-${d}T${hh}:${mi}:${ss}`);
  }
  return new Date(dateStr); // fallback
}

async function storeDataRealTimeHeartbeat(ip, port, fuelElectricity, gpsStatus, alarmStatus, powerStatus, accStatus, antiTheftStatus,voltageLevel, gsmSignal){
    const imei = await getImeiFromIp(ip, port);
    if(imei !== ""){
        const isExist = await isRealtimeDataExist(imei);
        if(isExist){
            const query = 'UPDATE realtime_data set fuelElectricity = ?, gpsStatus = ?, alarmStatus = ?, powerStatus = ?, accStatus = ?, antiTheftStatus = ?, voltageLevel = ?, gsmSignal = ?, lastHeartbeat = NOW() where imei = ?';
            await queryInsert(query, [fuelElectricity, gpsStatus, alarmStatus, powerStatus, accStatus, antiTheftStatus, voltageLevel, gsmSignal, imei]);
        }else{
            const query = 'INSERT INTO realtime_data (imei, fuelElectricity, gpsStatus, alarmStatus,  powerStatus, accStatus, antiTheftStatus, voltageLevel, gsmSignal, lastHeartbeat) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())';
            await queryInsert(query, [imei, fuelElectricity, gpsStatus, alarmStatus, powerStatus, accStatus, antiTheftStatus, voltageLevel, gsmSignal]);
        }
    }
}

async function getImeiFromIp(ip, port){
    try {
        const infoDevice = await querySelect(`select imei
            from gps_login_info
            where clientIP = "${ip}" and clientPort = "${port}"
            AND created_at >= NOW() - INTERVAL 1 DAY
            order by created_at desc;`);
        if(infoDevice != null && infoDevice.length > 0){
            return infoDevice[0].imei;
        }
        return "";
    } catch (err) {
        return "";
    }
}

async function  getLastData(imei){
    try {
        const infoDevice = await querySelect(`select *
            from realtime_data
            where imei = "${imei}" ;`);
        if(infoDevice != null && infoDevice.length > 0){
            return infoDevice[0];
        }
        return null;
    } catch (err) {
        return null;
    }
}


async function isRealtimeDataExist(imei){
    try {
        const infoDevice = await querySelect(`select imei
            from realtime_data
            where imei = "${imei}";`);
        if(infoDevice != null && infoDevice.length > 0){
            return true;
        }
        return false;
    } catch (err) {
        return false;
    }
}

async function checkDataKendaraan(ip, port, isLocationUpdate, lat, lon, speed) {
    const infoDevice = await querySelect(`select k.id, k.nomor_imei, k.plat_nomor, ak.akun
        from gps_login_info gli
        left join kendaraan k on gli.imei = k.nomor_imei
        left join akun_konsumen ak on k.konsumen_id = ak.konsumen_id
        where clientIP = "${ip}" and clientPort = "${port}";`);
    if(infoDevice != null && infoDevice.length > 0){
        writeLog(`= ----> ip : ${ip},  port : ${port}, akun : ${infoDevice[0].akun}, plat_nomor : ${infoDevice[0].plat_nomor}`);
        if(isLocationUpdate == 1){
            checkGeoFenceKendaraan(infoDevice[0].id, lat, lon);
            checkAlarmSettingKendaraan(infoDevice[0].id, lat, lon, speed);
        }
    }
}


async function checkAlarmSettingKendaraan(idkendaraan, lat, lon, speed) {
    const kendaraanSetting = await querySelect(`select * from kendaraan_settings where kendaraan_id = "${idkendaraan}";`);
    if(kendaraanSetting != null && kendaraanSetting.length > 0){
        if(kendaraanSetting[0].alarm_speeding == 1){
            const speedLimit = kendaraanSetting[0].speed_limit;
            if(speed > speedLimit){
                storeAlertSettingsToDB(idkendaraan, `berjalan ${speed}km/h melebihi batas ${speedLimit}km/h`, lat,  lon);
            }
        }
        if(kendaraanSetting[0].alarm_idle == 1){
            const idleTime = kendaraanSetting[0].max_idle_time;
        }
        if(kendaraanSetting[0].alarm_parking == 1){
            const alarmParking = kendaraanSetting[0].alarm_parking;
        }
        if(kendaraanSetting[0].alarm_offline == 1){
            
        }
    }else{
        writeLog(`= ----> perangkat tidak memiliki setting custom`);
    }
}

async function checkGeoFenceKendaraan(idkendaraan, lat, lon) {
    const kendaraanGeoFence = await querySelect(`select * from geo_fence where kendaraan_id = "${idkendaraan}";`);
    if(kendaraanGeoFence != null && kendaraanGeoFence.length > 0){
        const distance = getDistance(lat, lon, kendaraanGeoFence[0].latitude, kendaraanGeoFence[0].longitude);
        if(distance > 1){
            const existingAlert = await querySelect(`select * from alert_geofence where idkendaraan = "${idkendaraan}" and idgeofence = "${kendaraanGeoFence[0].id}" and DATE(created_at) = DATE(now());`);
            if(existingAlert == null || existingAlert.length == 0){
                //send firebase notification
                storeAlertGeoFenceToDB(idkendaraan, kendaraanGeoFence[0].id, distance, lat, lon);
            }
        }else{
            writeLog(`= ----> kendaraan di dalam geo fence ${distance}km`);
        }
    }else{
        writeLog(`= ----> perangkat tidak memiliki geo fence aktif`);
    }
}

async function sendAlertGeoFence() {
    const alertGeoFence = await querySelect(`SELECT ag.*, ifnull(ak.fcm_token, "") as fcm_token, CONCAT(k.plat_nomor, " berada diluar geo fence ",gf.nama) as message
        from alert_geofence ag
        left join kendaraan k on ag.idkendaraan = k.id
        left join geo_fence gf on ag.idgeofence = gf.id
        left join akun_konsumen ak on k.konsumen_id = ak.konsumen_id
        where notifSent = 0`);
    if(alertGeoFence != null && alertGeoFence.length > 0){
        writeLog(`= ----> alert geo fence ${alertGeoFence.length}`);
        for(const alert of alertGeoFence){
            if(alert.fcm_token != ""){
                sendFCM("Geo Fence Alert!!", alert.message, alert.fcm_token)
            }
            updateGeoFenceAlert(alert.id);
        }
    }else{
        writeLog(`= ----> tidak ada alert geo fence`);
    }
}

async function sendAlertSetting() {
    const alertSetting = await querySelect(`select ag.*, ifnull(ak.fcm_token, "") as fcm_token, CONCAT(k.plat_nomor, " ",ag.message) as message
        from alert_settings ag
        left join kendaraan k on ag.idkendaraan = k.id
        left join akun_konsumen ak on k.konsumen_id = ak.konsumen_id
        where notifSent = 0`);
    if(alertSetting != null && alertSetting.length > 0){
        writeLog(`= ----> alert setting ${alertSetting.length}`);
        for(const alert of alertSetting){
            if(alert.fcm_token != ""){
                sendFCM("Car Alert!!", alert.message, alert.fcm_token)
            }
            updateCarAlert(alert.id);
        }
    }else{
        writeLog(`= ----> tidak ada alert geo fence`);
    }
}


async function sendFCM(title, body, token){
    try {
        const message = {
            notification: {
                title: title,
                body: body,
            },
            token: token, // Token FCM dari device client
        };

        // Kirim FCM
        const response = await admin.messaging().send(message);
        writeLog(`= ----> Successfully sent FCM : ${response}`);
    } catch (error) {
        writeLog(`= ----> Error sending FCM: ${error}`);
    }
}

function getDistance(lat1, lon1, lat2, lon2) {
    const R = 6371; // Radius Bumi dalam kilometer
    const dLat = (lat2 - lat1) * (Math.PI / 180);
    const dLon = (lon2 - lon1) * (Math.PI / 180);
    
    const a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
              Math.cos(lat1 * (Math.PI / 180)) * Math.cos(lat2 * (Math.PI / 180)) *
              Math.sin(dLon / 2) * Math.sin(dLon / 2);
    
    const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
    return R * c; // Jarak dalam kilometer
}


function updateGeoFenceAlert(id){
    const query = 'UPDATE alert_geofence set notifSent = 1 where id = ?';
    queryInsert(query, [id]);
}
function updateCarAlert(id){
    const query = 'UPDATE alert_settings set notifSent = 1 where id = ?';
    queryInsert(query, [id]);
}
function updateResponseCommand(idCar, clientIP, clientPort, statusCommand, response){
    const query = 'UPDATE command_history set response = ?, status = ?, date_executed = NOW(), clientIP = ?, clientPort = ? where idcar = ? and status = 1';
    queryInsert(query, [response, statusCommand, clientIP, clientPort, idCar]);
}


function haversineDistance(lat1, lon1, lat2, lon2) {
    const R = 6371; // radius bumi dalam km
    const toRad = (deg) => deg * Math.PI / 180;

    const dLat = toRad(lat2 - lat1);
    const dLon = toRad(lon2 - lon1);

    const a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
              Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) *
              Math.sin(dLon / 2) * Math.sin(dLon / 2);

    const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));

    return R * c; // hasil dalam km
}



function queryInsert(query, param){
    return new Promise((resolve, reject) => {
        pool.getConnection((err, connection) => {
            if (err) {
                writeLog('Gagal menyisipkan data:', err.message, );
                writeLog(query);
                writeLog(param);
                writeLog(err);
                reject("Gagal menyisipkan data:" + err.message);
                return;
            }

            connection.query(query, param, (error, results) => {
                if (error) {
                    writeLog('Gagal menyisipkan data:', err.message, );
                    writeLog(query);
                    writeLog(param);
                    writeLog(error);
                    reject("Gagal menyisipkan data:" + err.message);
                } else {
                    writeLog('Data berhasil disimpan:', results);
                    resolve(results);
                }
                connection.release(); 
            });
        });
    });
}

function querySelect(query){
    return new Promise((resolve, reject) => {
        pool.getConnection((err, connection) => {
            if (err) {
                reject("❌ Query Error: " + err);
                return;
            }
    
            connection.query(query, [], (error, results) => {
                resolve(results);
                connection.release(); 
            });
        });
    });

}

// CRC calculation
function calculateCRCKermit(hexString) {
    const crcTable = [
      	 0x0000, 0x1189, 0x2312, 0x329B, 0x4624, 0x57AD, 0x6536, 0x74BF,
        0x8C48, 0x9DC1, 0xAF5A, 0xBED3, 0xCA6C, 0xDBE5, 0xE97E, 0xF8F7,
        0x1081, 0x0108, 0x3393, 0x221A, 0x56A5, 0x472C, 0x75B7, 0x643E,
        0x9CC9, 0x8D40, 0xBFDB, 0xAE52, 0xDAED, 0xCB64, 0xF9FF, 0xE876,
        0x2102, 0x308B, 0x0210, 0x1399, 0x6726, 0x76AF, 0x4434, 0x55BD,
        0xAD4A, 0xBCC3, 0x8E58, 0x9FD1, 0xEB6E, 0xFAE7, 0xC87C, 0xD9F5,
        0x3183, 0x200A, 0x1291, 0x0318, 0x77A7, 0x662E, 0x54B5, 0x453C,
        0xBDCB, 0xAC42, 0x9ED9, 0x8F50, 0xFBEF, 0xEA66, 0xD8FD, 0xC974,
        0x4204, 0x538D, 0x6116, 0x709F, 0x0420, 0x15A9, 0x2732, 0x36BB,
        0xCE4C, 0xDFC5, 0xED5E, 0xFCD7, 0x8868, 0x99E1, 0xAB7A, 0xBAF3,
        0x5285, 0x430C, 0x7197, 0x601E, 0x14A1, 0x0528, 0x37B3, 0x263A,
        0xDECD, 0xCF44, 0xFDDF, 0xEC56, 0x98E9, 0x8960, 0xBBFB, 0xAA72,
        0x6306, 0x728F, 0x4014, 0x519D, 0x2522, 0x34AB, 0x0630, 0x17B9,
        0xEF4E, 0xFEC7, 0xCC5C, 0xDDD5, 0xA96A, 0xB8E3, 0x8A78, 0x9BF1,
        0x7387, 0x620E, 0x5095, 0x411C, 0x35A3, 0x242A, 0x16B1, 0x0738,
        0xFFCF, 0xEE46, 0xDCDD, 0xCD54, 0xB9EB, 0xA862, 0x9AF9, 0x8B70,
        0x8408, 0x9581, 0xA71A, 0xB693, 0xC22C, 0xD3A5, 0xE13E, 0xF0B7,
        0x0840, 0x19C9, 0x2B52, 0x3ADB, 0x4E64, 0x5FED, 0x6D76, 0x7CFF,
        0x9489, 0x8500, 0xB79B, 0xA612, 0xD2AD, 0xC324, 0xF1BF, 0xE036,
        0x18C1, 0x0948, 0x3BD3, 0x2A5A, 0x5EE5, 0x4F6C, 0x7DF7, 0x6C7E,
        0xA50A, 0xB483, 0x8618, 0x9791, 0xE32E, 0xF2A7, 0xC03C, 0xD1B5,
        0x2942, 0x38CB, 0x0A50, 0x1BD9, 0x6F66, 0x7EEF, 0x4C74, 0x5DFD,
        0xB58B, 0xA402, 0x9699, 0x8710, 0xF3AF, 0xE226, 0xD0BD, 0xC134,
        0x39C3, 0x284A, 0x1AD1, 0x0B58, 0x7FE7, 0x6E6E, 0x5CF5, 0x4D7C,
        0xC60C, 0xD785, 0xE51E, 0xF497, 0x8028, 0x91A1, 0xA33A, 0xB2B3,
        0x4A44, 0x5BCD, 0x6956, 0x78DF, 0x0C60, 0x1DE9, 0x2F72, 0x3EFB,
        0xD68D, 0xC704, 0xF59F, 0xE416, 0x90A9, 0x8120, 0xB3BB, 0xA232,
        0x5AC5, 0x4B4C, 0x79D7, 0x685E, 0x1CE1, 0x0D68, 0x3FF3, 0x2E7A,
        0xE70E, 0xF687, 0xC41C, 0xD595, 0xA12A, 0xB0A3, 0x8238, 0x93B1,
        0x6B46, 0x7ACF, 0x4854, 0x59DD, 0x2D62, 0x3CEB, 0x0E70, 0x1FF9,
        0xF78F, 0xE606, 0xD49D, 0xC514, 0xB1AB, 0xA022, 0x92B9, 0x8330,
        0x7BC7, 0x6A4E, 0x58D5, 0x495C, 0x3DE3, 0x2C6A, 0x1EF1, 0x0F78,
    ];

    let crc = 0xFFFF;
    const data = Buffer.from(hexString, 'hex');

    for (const byte of data) {
        crc = (crc >> 8) ^ crcTable[(crc ^ byte) & 0xFF];
    }
    const crcHex = ((~crc & 0xFFFF) >>> 0).toString(16).toUpperCase();
    return crcHex.padStart(4, '0');
}

function getHexLength(hexString) {
    // Hitung panjang byte dari hex string
    let lengthInBytes = hexString.length / 2;
    
    // Konversi ke hex (2 digit) dan pastikan dalam format uppercase
    return lengthInBytes.toString(16).toUpperCase().padStart(2, '0');
}

function writeLog(message) {
    // const timestamp = new Date().toISOString();
    // const logMessage = `[${timestamp}] ${message}\n`;
    // console.log(logMessage);

    // fs.appendFile('server.log', logMessage, (err) => {
    //     if (err) {
    //         console.error('Error writing to log file:', err);
    //     }
    // });
}

function writeLogDebug(message) {
    const timestamp = new Date().toISOString();
    const logMessage = `[${timestamp}] ${message}\n`;
    console.log(logMessage);

    fs.appendFile('server.log', logMessage, (err) => {
        if (err) {
            console.error('Error writing to log file:', err);
        }
    });
}


// WebSocket server for broadcasting GPS data to clients
io.on('connection', (socket) => {
    writeLog('WebSocket client connected');

    var socketId = socket.id;
    var clientIp = socket.request.headers['x-forwarded-for'] || sock.request.connection.remoteAddress;;
    
    writeLog(`${clientIp}:id:${socketId}`);

    socket.on('disconnect', () => {
        writeLog('WebSocket client disconnected');
    });
});



// Start WebSocket server
const webSocketPort = 4000;
server.listen(webSocketPort, () => {
    console.log(`WebSocket server running on port ${webSocketPort}`);
});
