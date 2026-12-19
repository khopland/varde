package io.github.khopland.varde.feed.web;

import java.io.StringWriter;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BiConsumer;

import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamWriter;

import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedFormat;
import io.github.khopland.varde.feed.FeedPage;

import org.jspecify.annotations.Nullable;

/**
 * Serves a published feed as Atom (RFC 4287), with links to older entries (RFC 5005):
 *
 * <pre>{@code
 * AtomFormat.of("Orders", (event, item) -> item
 *     .title("Order " + event.key() + " was paid")
 *     .link("https://shop.example.com/orders/" + event.key()))
 * }</pre>
 *
 * <p>The mapper gets each event with an item that has its id and time, and its key (or else its id) as
 * the title. Text is written as text, so readers show markup in it literally; see {@link #withHtmlContent}.
 *
 * @param <E> event type
 */
public final class AtomFormat<E> implements FeedFormat<E> {

    private final String title;
    private final BiConsumer<? super FeedEvent<E>, ? super FeedItem.Builder> mapper;
    private final String author;
    private final @Nullable String id;
    private final boolean htmlContent;

    private AtomFormat(
        String title,
        BiConsumer<? super FeedEvent<E>, ? super FeedItem.Builder> mapper,
        String author,
        @Nullable String id,
        boolean htmlContent
    ) {
        this.title = Objects.requireNonNull(title, "title");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.author = Objects.requireNonNull(author, "author");
        this.id = id;
        this.htmlContent = htmlContent;
    }

    /** A feed called {@code title}, which also stands as its author unless {@link #withAuthor} names one. */
    public static <E> AtomFormat<E> of(
        String title,
        BiConsumer<? super FeedEvent<E>, ? super FeedItem.Builder> mapper
    ) {
        return new AtomFormat<>(title, mapper, title, null, false);
    }

    public AtomFormat<E> withAuthor(String author) {
        return new AtomFormat<>(title, mapper, author, id, htmlContent);
    }

    /**
     * Sets the feed's permanent id, an IRI. Without one it is derived from the published feed's name; set
     * it if several applications publish feeds with the same name.
     */
    public AtomFormat<E> withId(String id) {
        return new AtomFormat<>(title, mapper, author, Objects.requireNonNull(id, "id"), htmlContent);
    }

    /** Marks items' content as HTML. The mapper must escape what it puts there from events. */
    public AtomFormat<E> withHtmlContent() {
        return new AtomFormat<>(title, mapper, author, id, true);
    }

    @Override
    public String contentType() {
        return "application/atom+xml;charset=UTF-8";
    }

    @Override
    public byte[] render(FeedPage<E> page) throws XMLStreamException {
        StringWriter out = new StringWriter();
        XMLStreamWriter xml = XMLOutputFactory.newDefaultFactory().createXMLStreamWriter(out);
        xml.writeStartDocument("UTF-8", "1.0");
        xml.writeStartElement("feed");
        xml.writeDefaultNamespace(XmlFeeds.ATOM);
        element(xml, "id", id != null ? id : derivedId(page.feed()));
        element(xml, "title", title);
        element(xml, "updated", page.updated().toString());
        xml.writeStartElement("author");
        element(xml, "name", author);
        xml.writeEndElement();
        link(xml, "self", page.address().toString());
        URI older = page.older();
        if (older != null) {
            link(xml, "next", older.toString());
        }
        for (FeedEvent<E> event : page.events()) {
            entry(xml, Items.of(event, mapper));
        }
        xml.writeEndElement();
        xml.writeEndDocument();
        xml.close();
        return out.toString().getBytes(StandardCharsets.UTF_8);
    }

    private void entry(XMLStreamWriter xml, FeedItem item) throws XMLStreamException {
        String itemTitle = Objects.requireNonNullElse(item.title(), item.id());
        xml.writeStartElement("entry");
        element(xml, "id", item.id());
        element(xml, "title", itemTitle);
        element(xml, "updated", item.time().toString());
        Instant published = item.published();
        if (published != null) {
            element(xml, "published", published.toString());
        }
        String link = item.link();
        if (link != null) {
            link(xml, "alternate", link);
        }
        if (item.summary() != null) {
            element(xml, "summary", item.summary());
        }
        String content = item.content();
        if (content != null) {
            xml.writeStartElement("content");
            xml.writeAttribute("type", htmlContent ? "html" : "text");
            xml.writeCharacters(valid(content));
            xml.writeEndElement();
        } else if (link == null) {
            element(xml, "content", itemTitle); // an entry needs a link or content
        }
        xml.writeEndElement();
    }

    private static String derivedId(String feed) {
        return "urn:uuid:" + UUID.nameUUIDFromBytes(("varde-feed:" + feed).getBytes(StandardCharsets.UTF_8));
    }

    private static void link(XMLStreamWriter xml, String rel, String href) throws XMLStreamException {
        xml.writeEmptyElement("link");
        xml.writeAttribute("rel", rel);
        xml.writeAttribute("href", valid(href));
    }

    private static void element(XMLStreamWriter xml, String name, String text) throws XMLStreamException {
        xml.writeStartElement(name);
        xml.writeCharacters(valid(text));
        xml.writeEndElement();
    }

    /** Replaces characters XML has no way to write, one of which would make the whole document unreadable. */
    private static String valid(String text) {
        if (text.codePoints().allMatch(AtomFormat::isXml)) {
            return text;
        }
        StringBuilder out = new StringBuilder(text.length());
        text.codePoints().forEach(c -> out.appendCodePoint(isXml(c) ? c : 0xFFFD));
        return out.toString();
    }

    private static boolean isXml(int c) {
        return c == '\t' || c == '\n' || c == '\r' || (c >= 0x20 && c <= 0xD7FF) || (c >= 0xE000 && c <= 0xFFFD) || c >= 0x10000;
    }
}
