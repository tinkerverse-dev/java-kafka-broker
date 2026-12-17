JAVAC ?= javac
JAVA ?= java
JFLAGS ?= -Xlint:all -Werror -encoding UTF-8

MAIN_SRCS = \
	src/main/java/dev/tinkerverse/kafka/SegmentLog.java \
	src/main/java/dev/tinkerverse/kafka/TopicManager.java \
	src/main/java/dev/tinkerverse/kafka/OffsetStore.java \
	src/main/java/dev/tinkerverse/kafka/ConsumerGroupCoordinator.java \
	src/main/java/dev/tinkerverse/kafka/Protocol.java \
	src/main/java/dev/tinkerverse/kafka/KafkaBrokerServer.java \
	src/main/java/dev/tinkerverse/kafka/KafkaClient.java \
	src/main/java/dev/tinkerverse/kafka/BrokerMain.java

TEST_SRCS = src/test/java/dev/tinkerverse/kafka/TestRunner.java

.PHONY: all test clean

all:
	@mkdir -p build/classes
	$(JAVAC) $(JFLAGS) -d build/classes $(MAIN_SRCS)

test: all
	@mkdir -p build/test-classes
	$(JAVAC) $(JFLAGS) -cp build/classes -d build/test-classes $(TEST_SRCS)
	$(JAVA) -ea -cp build/classes:build/test-classes dev.tinkerverse.kafka.TestRunner

clean:
	rm -rf build *.class
