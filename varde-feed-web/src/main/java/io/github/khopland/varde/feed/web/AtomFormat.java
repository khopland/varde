package io.github.khopland.varde.feed.web;

import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BiFunction;

import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamWriter;

import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedFormat;
import io.github.khopland.varde.feed.FeedPage;

import org.jetbrains.annotations.ApiStatus.Experimental;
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
 * the title, and returns the item to write. Text is written as text, so readers show markup in it literally; see {@link #withHtmlContent}.
 *
 * @param <E> event type
 */
@Experimental
public record AtomFormat<E>(
    String title,
    BiFunction<? super FeedEvent<E>, ? super FeedItem, FeedItem> mapper,
    String author,
    @Nullable String id,
    boolean htmlContent
) implements FeedFormat<E> {

    public AtomFormat {
        Objects.requireNonNull(title, "title");
        Objects.requireNonNull(mapper, "mapper");
        Objects.requireNonNull(author, "author");
    }

    /** A feed called {@code title}, which also stands as its author unless {@link #withAuthor} names one. */
    public static <E> AtomFormat<E> of(String title, BiFunction<? super FeedEvent<E>, ? super FeedItem, FeedItem> mapper) {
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
        element(xml, "updated", page.updated());
        xml.writeStartElement("author");
        element(xml, "name", author);
        xml.writeEndElement();
        link(xml, "self", page.address());
        link(xml, "next", page.older());
        for (FeedEvent<E> event : page.events()) {
            entry(xml, item(event, mapper));
        }
        xml.writeEndElement();
        xml.writeEndDocument();
        xml.close();
        return out.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** What a format writes for an event. */
    static <E> FeedItem item(FeedEvent<E> event, BiFunction<? super FeedEvent<E>, ? super FeedItem, FeedItem> mapper) {
        String id = "urn:uuid:" + event.id();
        return mapper.apply(event, new FeedItem(id, event.publishedAt(), event.publishedAt(),
            Objects.requireNonNullElse(event.key(), id), null, null, null, ""));
    }

    private void entry(XMLStreamWriter xml, FeedItem item) throws XMLStreamException {
        String itemTitle = Objects.requireNonNullElse(item.title(), item.id());
        boolean bare = item.content() == null && item.link() == null; // an entry needs a link or content
        xml.writeStartElement("entry");
        element(xml, "id", item.id());
        element(xml, "title", itemTitle);
        element(xml, "updated", item.time());
        element(xml, "published", item.published());
        link(xml, "alternate", item.link());
        element(xml, "summary", item.summary());
        element(xml, "content", bare ? itemTitle : item.content(), "type", htmlContent && !bare ? "html" : "text");
        xml.writeEndElement();
    }

    private static String derivedId(String feed) {
        return "urn:uuid:" + UUID.nameUUIDFromBytes(("varde-feed:" + feed).getBytes(StandardCharsets.UTF_8));
    }

    private static void link(XMLStreamWriter xml, String rel, @Nullable Object href) throws XMLStreamException {
        if (href != null) {
            element(xml, "link", "", "rel", rel, "href", href.toString());
        }
    }

    /** An element with these attributes, names and values in turn, unless there is nothing to say. */
    private static void element(XMLStreamWriter xml, String name, @Nullable Object text, String... attributes) throws XMLStreamException {
        if (text != null) {
            xml.writeStartElement(name);
            for (int i = 0; i < attributes.length; i += 2) {
                xml.writeAttribute(attributes[i], valid(attributes[i + 1]));
            }
            xml.writeCharacters(valid(text.toString()));
            xml.writeEndElement();
        }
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
