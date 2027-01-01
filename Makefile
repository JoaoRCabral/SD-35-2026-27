compile:
	javac -d bin src/*.java

server:
	java -cp bin Server -p 12345 -T 10 -Lc 100 -Li 500

server-testes:
	java -cp bin Server -p 12345 -T 1 -Lc 100000 -Li 1000000

client:
	java -cp bin ClientUI localhost 12345

clean:
	rm -rf bin

agent-a:
	java -jar agent.jar A 9001 4

agent-b:
	java -jar agent.jar B 9002 4

agent-c:
	java -jar agent.jar C 9003 4

testes:
	java -cp bin TestesDesempenho