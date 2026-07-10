# TFM
### Sistema integrado de localización y monitorización de actividad mediante wearables UWB para entornos asistenciales

## Comunicación con `qorvo DWM3001CDK`

Instalar JLink de SEGGER 
> https://www.segger.com/downloads/jlink/

En Fedora el programa no se "añade correctamente al Path". La suite de SEGGER instalada se encuentra en el directorio:
> `/opt/SEGGER/JLink`

Y dentro de él, el programa es:
> `JLinkExe`

Una vez conectada la placa por el puerto para comunicar con el j-link, comprobar si comunica con:
> `lsusb | grep -i j-link`

El resultado esperado debería ser:
> `Bus 001 Device 005: ID 1366:0105 SEGGER J-Link`

### Comprobar que JLink se conecta con la placa

Ejecutar JLink (teniendo la placa conectada):

>`/opt/SEGGER/JLink/JLinkExe`

Dentro de la CLI de JLink ejecutar:
>`J-Link>connect`

En el dispositivo a conectar, para esta placa es:
>`Device>NRF52833_XXAA`

En la interfaz, para esta placa es `SWD`:
~~~
Please specify target interface:
  J) JTAG (Default)
  S) SWD
  T) cJTAG
TIF>S
~~~

Por último en velocidad usar `4000 kHz`.

El resultado de todo el proceso debe ser algo así:
~~~
/opt/SEGGER/JLink/JLinkExe 
SEGGER J-Link Commander V8.98 (Compiled Jan  7 2026 18:27:48)
DLL version V8.98, compiled Jan  7 2026 18:26:43

Connecting to J-Link via USB...O.K.
Firmware: J-Link OB-STM32F072-128KB-CortexM compiled Dec 10 2025 15:52:22
Hardware version: V1.00
J-Link uptime (since boot): 0d 00h 01m 59s
S/N: 760204895
USB speed mode: Full speed (12 MBit/s)
VTref=3.300V


Type "connect" to establish a target connection, '?' for help
J-Link>connect
Please specify device / core. <Default>: Unspecified
Type '?' for selection dialog
Device>NRF52833_XXAA
Please specify target interface:
  J) JTAG (Default)
  S) SWD
  T) cJTAG
TIF>S
Specify target interface speed [kHz]. <Default>: 4000 kHz
Speed>
Device "NRF52833_XXAA" selected.


Connecting to target via SWD
InitTarget() start
InitTarget() end - Took 3.21ms
Found SW-DP with ID 0x2BA01477
DPIDR: 0x2BA01477
CoreSight SoC-400 or earlier
Scanning AP map to find all available APs
AP[2]: Stopped AP scan as end of AP map has been reached
AP[0]: AHB-AP (IDR: 0x24770011, ADDR: 0x00000000)
AP[1]: JTAG-AP (IDR: 0x02880000, ADDR: 0x01000000)
Iterating through AP map to find AHB-AP to use
AP[0]: Core found
AP[0]: AHB-AP ROM base: 0xE00FF000
CPUID register: 0x410FC241. Implementer code: 0x41 (ARM)
Found Cortex-M4 r0p1, Little endian.
FPUnit: 6 code (BP) slots and 2 literal slots
CoreSight components:
ROMTbl[0] @ E00FF000
[0][0]: E000E000 CID B105E00D PID 000BB00C SCS-M7
[0][1]: E0001000 CID B105E00D PID 003BB002 DWT
[0][2]: E0002000 CID B105E00D PID 002BB003 FPB
[0][3]: E0000000 CID B105E00D PID 003BB001 ITM
[0][4]: E0040000 CID B105900D PID 000BB9A1 TPIU
[0][5]: E0041000 CID B105900D PID 000BB925 ETM
Memory zones:
  Zone: "Default" Description: Default access mode
Cortex-M4 identified.
~~~
### Flashear un nuevo firmware

Cargar el nuevo firmware. Hay que indicar el archivo (dando la ruta completa si fuese necesario0):
>`J-Link>loadfile DWM3001CDK-DW3_QM33_SDK_UCI-FreeRTOS.hex`

Tras esto resetear:
>`J-Link>r`

Y desconectar para desenganchar la placa:
>`J-Link>q`

El proceso completo es el siguiente:
~~~
J-Link>loadfile DWM3001CDK-DW3_QM33_SDK_UCI-FreeRTOS.hex
'loadfile': Performing implicit reset & halt of MCU.
Reset type: NORMAL (https://kb.segger.com/J-Link_Reset_Strategies)
Reset: Halt core after reset via DEMCR.VC_CORERESET.
Reset: Reset device via AIRCR.SYSRESETREQ.
Downloading file [DWM3001CDK-DW3_QM33_SDK_UCI-FreeRTOS.hex]...
J-Link: Flash download: Bank 0 @ 0x00000000: 1 range affected (466944 bytes)
J-Link: Flash download: Total: 5.632s (Prepare: 0.133s, Compare: 0.066s, Erase: 0.000s, Program & Verify: 5.335s, Restore: 0.096s)
J-Link: Flash download: Program & Verify speed: 85 KB/s
O.K.
J-Link>r
Reset delay: 0 ms
Reset type: NORMAL (https://kb.segger.com/J-Link_Reset_Strategies)
Reset: Halt core after reset via DEMCR.VC_CORERESET.
Reset: Reset device via AIRCR.SYSRESETREQ.
J-Link>q
~~~

### Comunicación y carga de scripts en la placa

Una vez conectada la placa al usb (**utilizando el otro puerto micro USB**) comprobar que el sistema lo reconoce:
>`sudo dmesg | tail`

El resultado debería ser algo así:

~~~
>sudo dmesg | tail

[29355.879080] atkbd serio0: Use 'setkeycodes 75 <keycode>' to make it known.
[29376.266259] usb 1-4: new full-speed USB device number 5 using xhci_hcd
[29376.392047] usb 1-4: New USB device found, idVendor=1915, idProduct=520f, bcdDevice= 1.00
[29376.392065] usb 1-4: New USB device strings: Mfr=1, Product=2, SerialNumber=3
[29376.392073] usb 1-4: Product: nRF52 USB Product
[29376.392080] usb 1-4: Manufacturer: Nordic Semiconductor
[29376.392086] usb 1-4: SerialNumber: F8B70DA0BADC
[29376.419851] cdc_acm 1-4:1.0: ttyACM0: USB ACM device
[29376.419871] usbcore: registered new interface driver cdc_acm
[29376.419873] cdc_acm: USB Abstract Control Model driver for USB modems and ISDN adapters

~~~

En el mensaje de salida indica que se encuentra en el puerto serie `ttyACM0`.

Para comprobar que se puede contactar mediante python se puede usar este script:

~~~ python
import serial

ser = serial.Serial("/dev/ttyACM0", 115200, timeout=1)
print("Puerto abierto:", ser.is_open)
~~~

## Comunicación con `Google Pixel Watch 3`

>#### **`WARNING`**

Es bastante probable que se necesite vinvular el reloj a un smartphone para poder habilitar las funciones de desarrollador. A la hora de vincular el reloj con el smartphone conviene dar permisos de ubicación a la aplicación de Google Smart Watch.

Del mismo modo, conviene conectar tanto reloj como máquina a la misma red Wifi para poder habilitar si se necesita el debug vía Wifi.

### Activar opciones de desarrollador

Swipe para desplegar el menú superior -> Ajustes -> Sistema -> Información -> Versiones.

Una vez en ese menú localizar el **Número de compilación AKA Build Number**.

Pulsar rápida y repetidamente sobre el número de compilación hasta que aparezca el mensaje que indica que se ha desbloqueado el modo desarrollador.

Una vez desbloqueado debe aparecer un nuevo menú en ajuste justo debajo de `Sistema`.

Dentro de las opciones de desarrollador se puede activar la depuración ADB y la depuración inalambrica.

### Conexión con ADB

**Comprobar que el sistema reconoce al reloj**

Mediante `lsusb` debería verse algo así además de otra información:

> `Bus 003 Device 004: ID 18d1:4e11 Google Inc. Nexus One`

Mediante `sudo dmesg -w` debería obtenerse esta información:

~~~
[32000.195285] usb 3-1: USB disconnect, device number 2
[32000.453817] usb 3-1: new high-speed USB device number 3 using xhci_hcd
[32002.036267] pcieport 0000:00:1b.4: PME: Spurious native interrupt!
[32002.264694] usb 3-1: new high-speed USB device number 4 using xhci_hcd
[32002.399716] usb 3-1: New USB device found, idVendor=18d1, idProduct=4e11, bcdDevice= 6.06
[32002.399732] usb 3-1: New USB device strings: Mfr=1, Product=2, SerialNumber=3
[32002.399740] usb 3-1: Product: Pixel Watch 3
[32002.399746] usb 3-1: Manufacturer: Google
[32002.399751] usb 3-1: SerialNumber: 48021JEAYL0APT
~~~

Esto indica que el sistema reconoce el reloj como tal.

**Comprobar que ADB reconoce al reloj**

Inicialmente, el resultado de la orden `adb devices -l` debería ser lo siguiente:
~~~
List of devices attached
48021JEAYL0APT         unauthorized usb:3-1 transport_id:1
~~~

El reloj entonces preguntará si quiere permitir el debug mediante usb. Pulsar aceptar y el resultado de `adb devices -l` debería ser:

~~~
List of devices attached
48021JEAYL0APT         device usb:3-1 product:luna model:Pixel_Watch_3 device:luna transport_id:1
~~~

Para acceder al sistema del reloj usar:

>`adb shell`

### **`Orden especial cada vez que se encienda el reloj`**: 
> `adb shell cmd uwb enable-uwb-hw`


### Compilar la app de android

>`./gradlew :wear:assembleDebug`


### Instalar la APK con el reloj conectado

>`./adb install wear-debug.apk`

### Logcat vía adb

Hay que estar conectado con el cable de carga

>`./adb logcat -s UWBRanging:* UwbService:* MqttAckRouter:* AndroidRuntime:E`

### Lanzar el script de Python

Para el caso de mi Fedora Linux, debe lanzarse con sudo para tener permiso de comunicación con la qorvo:

`sudo /home/lassy/MasterUGR/TFM/new_python_script/venv/bin/python /home/lassy/MasterUGR/TFM/new_python_script/mqtt_uwb_v2.py`

