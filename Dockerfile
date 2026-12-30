FROM eclipse-temurin:17-jdk AS build
WORKDIR /src
COPY DiceServer.java index.html /src/
COPY human.webp warrior.webp knight.webp mage.webp wizard.webp chest.webp /src/
RUN mkdir -p classes && javac -encoding UTF-8 -d classes DiceServer.java \
 && cp index.html classes/index.html \
 && mkdir -p classes/img && cp human.webp warrior.webp knight.webp mage.webp wizard.webp chest.webp classes/img/ \
 && printf 'Main-Class: DiceServer\n' > manifest.mf \
 && jar cfm DiceServer.jar manifest.mf -C classes .
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/DiceServer.jar /app/DiceServer.jar
ENV PORT=8080
EXPOSE 8080
CMD ["java", "-jar", "DiceServer.jar"]
