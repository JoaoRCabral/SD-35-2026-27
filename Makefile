compile:
	javac -d bin src/*.java

server:
	java -cp bin Server -p 12345 -T 10 -Lc 100 -Li 500

client:
	java -cp bin ClientUI localhost 12345

clean:
	rm -rf bin