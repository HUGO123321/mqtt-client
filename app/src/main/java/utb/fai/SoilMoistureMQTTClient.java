package utb.fai;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;

import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

public class SoilMoistureMQTTClient {

    private static final long HUMIDITY_INTERVAL_SECONDS = 10;
    private static final long IRRIGATION_TIMEOUT_SECONDS = 30;

    private final HumiditySensor humiditySensor;
    private final IrrigationSystem irrigationSystem;

    // MQTT prikazy se zpracovavaji mimo Paho callback vlakno.
    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(3);

    private final Object stateLock = new Object();

    private MqttClient client;
    private ScheduledFuture<?> irrigationTimeout;
    private boolean humidityFaultReported;
    private boolean irrigationFaultReported;

    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    public void start() {
        try {
            client = new MqttClient(Config.BROKER, Config.CLIENT_ID);

            MqttConnectOptions options = new MqttConnectOptions();
            options.setAutomaticReconnect(true);
            options.setCleanSession(true);

            client.setCallback(new MqttCallback() {
                @Override
                public void connectionLost(Throwable cause) {
                    System.err.println("MQTT connection lost: "
                            + (cause == null ? "unknown reason" : cause.getMessage()));
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String command = new String(
                            message.getPayload(), StandardCharsets.UTF_8
                    ).trim();

                    scheduler.execute(() -> handleCommandSafely(command));
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                    // QoS 0 zpravy nevyzaduji dalsi zpracovani.
                }
            });

            client.connect(options);
            client.subscribe(Config.TOPIC_IN, 1);

            scheduler.scheduleAtFixedRate(
                    this::publishHumiditySafely,
                    0,
                    HUMIDITY_INTERVAL_SECONDS,
                    TimeUnit.SECONDS
            );

        } catch (MqttException | RuntimeException e) {
            System.err.println("Unable to start MQTT client: " + e.getMessage());
            scheduler.shutdownNow();
        }
    }

    private void handleCommandSafely(String command) {
        try {
            handleCommand(command);
        } catch (RuntimeException e) {
            System.err.println("Unable to handle MQTT command '" + command
                    + "': " + e.getMessage());
        }
    }

    private void handleCommand(String command) {
        switch (command) {
            case Config.REQUEST_GET_HUMIDITY:
                publishHumiditySafely();
                break;
            case Config.REQUEST_GET_STATUS:
                publishCurrentIrrigationStatus();
                break;
            case Config.REQUEST_START_IRRIGATION:
                startIrrigation();
                break;
            case Config.REQUEST_STOP_IRRIGATION:
                stopIrrigation();
                break;
            default:
                break;
        }
    }

    private void publishHumiditySafely() {
        synchronized (stateLock) {
            try {
                float value = humiditySensor.readRAWValue();

                if (humiditySensor.hasFault()) {
                    if (!humidityFaultReported) {
                        publish(Config.RESPONSE_FAULT + ";"
                                + FaultType.HUMIDITY_SENSOR_FAULT);
                        humidityFaultReported = true;
                    }
                    return;
                }

                publish(Config.RESPONSE_HUMIDITY + ";" + Float.toString(value));
            } catch (RuntimeException | MqttException e) {
                System.err.println("Unable to publish humidity: " + e.getMessage());
            }
        }
    }

    private void startIrrigation() {
        synchronized (stateLock) {
            try {
                if (irrigationSystem.hasFault()) {
                    reportIrrigationFault();
                    return;
                }

                if (!irrigationSystem.isActive()) {
                    irrigationSystem.activate();
                }

                if (irrigationSystem.hasFault()) {
                    reportIrrigationFault();
                    return;
                }

                // Kazdy uspesny start obnovi timeout na dalsich 30 sekund.
                if (irrigationTimeout != null) {
                    irrigationTimeout.cancel(false);
                }

                irrigationTimeout = scheduler.schedule(
                        this::stopIrrigation,
                        IRRIGATION_TIMEOUT_SECONDS,
                        TimeUnit.SECONDS
                );

                publishIrrigationStatus();
            } catch (RuntimeException | MqttException e) {
                System.err.println("Unable to start irrigation: " + e.getMessage());
            }
        }
    }

    private void stopIrrigation() {
        synchronized (stateLock) {
            ScheduledFuture<?> timeout = irrigationTimeout;
            irrigationTimeout = null;

            if (timeout != null && !timeout.isDone()) {
                timeout.cancel(false);
            }

            try {
                if (irrigationSystem.hasFault()) {
                    reportIrrigationFault();
                    return;
                }

                if (irrigationSystem.isActive()) {
                    irrigationSystem.deactivate();
                }

                // Deaktivace muze odhalit poruchu; v takovem pripade
                // neposilame nepravdivy stav irrigation_off.
                if (irrigationSystem.hasFault()) {
                    reportIrrigationFault();
                    return;
                }

                publishIrrigationStatus();
            } catch (RuntimeException | MqttException e) {
                System.err.println("Unable to stop irrigation: " + e.getMessage());
            }
        }
    }

    private void publishCurrentIrrigationStatus() {
        synchronized (stateLock) {
            try {
                if (irrigationSystem.hasFault()) {
                    reportIrrigationFault();
                    return;
                }

                publishIrrigationStatus();
            } catch (MqttException e) {
                System.err.println("Unable to publish irrigation status: "
                        + e.getMessage());
            }
        }
    }

    private void publishIrrigationStatus() throws MqttException {
        String state = irrigationSystem.isActive()
                ? "irrigation_on"
                : "irrigation_off";
        publish(Config.RESPONSE_STATUS + ";" + state);
    }

    private void reportIrrigationFault() throws MqttException {
        if (!irrigationFaultReported) {
            publish(Config.RESPONSE_FAULT + ";"
                    + FaultType.IRRIGATION_SYSTEM_FAULT);
            irrigationFaultReported = true;
        }
    }

    private void publish(String payload) throws MqttException {
        if (client == null || !client.isConnected()) {
            return;
        }

        MqttMessage message = new MqttMessage(
                payload.getBytes(StandardCharsets.UTF_8)
        );
        message.setQos(0);
        message.setRetained(false);
        client.publish(Config.TOPIC_OUT, message);
    }
}
